//! A record of a sink of the Debezium format, turned back into the event it was made from
//! (notes/v1.0-spec.md 3.5), so that the comparisons with the source run on it unchanged.
//!
//! The rules are written down here again from the table in notes/operations.md 10: nothing
//! is shared with the pipeline. A record does not say which types its columns have; the
//! headers `oid` and `schema_version` name the version of the table's schema that does.
//!
//! What the format does not keep cannot be compared: the options of a TRUNCATE (the event
//! says `"flags": "unknown"`), and the value of a type in [`LOST`], for which a sink with
//! such a column is refused.
use anyhow::{bail, ensure, Context, Result};
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;

/// What stands for a value the server did not send.
const UNSENT: &str = "__debezium_unavailable_value";
const UNSENT_BASE64: &str = "X19kZWJleml1bV91bmF2YWlsYWJsZV92YWx1ZQ==";
const UNSENT_UUID: &str = "b68a35a7-17ad-35b3-af2a-ae46edb4545a";
const DAY: i64 = 86_400_000_000;

/// Types whose text cannot be made from the record: the zone of a `timetz`, the length of a
/// `varbit`, the locale's form of `money`, the digits of a float in an array; and `bit` and
/// `point`, which could be but are not.
const LOST: [i64; 12] = [
    790, 791, 1266, 1270, 1560, 1561, 1562, 1563, 600, 1017, 1021, 1022,
];

#[derive(Debug, Clone)]
struct Column {
    name: String,
    oid: i64,
    type_mod: i64,
    key: bool,
}

/// One version of a table's schema, as the topic of schemas has it.
#[derive(Debug, Clone)]
pub struct Schema {
    schema: String,
    table: String,
    /// `d`, `i`, `f` or `n`.
    identity: String,
    columns: Vec<Column>,
}

/// By the table's OID and the number of the version.
pub type Schemas = BTreeMap<(i64, i64), Schema>;

impl Schema {
    pub fn read(value: &Value) -> Result<Self> {
        let text = |value: &Value, name: &str| -> Result<String> {
            let text = value[name].as_str();
            Ok(text.with_context(|| format!("schema: {name}"))?.to_owned())
        };
        let columns = value["columns"].as_array().context("schema: columns")?;
        let columns = columns.iter().map(|column| {
            Ok(Column {
                name: text(column, "name")?,
                oid: column["type_oid"].as_i64().context("schema: type_oid")?,
                type_mod: column["type_mod"].as_i64().context("schema: type_mod")?,
                key: column["key"].as_bool().context("schema: key")?,
            })
        });
        Ok(Self {
            schema: text(value, "schema")?,
            table: text(value, "table")?,
            identity: text(value, "replica_identity")?,
            columns: columns.collect::<Result<_>>()?,
        })
    }

    /// Refuses a table whose values cannot be compared.
    pub fn comparable(&self) -> Result<()> {
        for column in &self.columns {
            ensure!(
                !LOST.contains(&column.oid),
                "the column {} of {}.{} has a type (OID {}) whose values the Debezium format \
                 does not keep as the source has them: such a sink cannot be compared",
                column.name,
                self.schema,
                self.table,
                column.oid
            );
        }
        Ok(())
    }

    fn named(&self) -> bool {
        matches!(self.identity.as_str(), "d" | "i")
    }
}

/// The headers of a record that are read here.
#[derive(Debug, Default)]
pub struct Headers {
    pub lsn: u64,
    pub part: Option<String>,
    pub oid: Option<String>,
    pub schema_version: Option<String>,
    pub newkey: Option<String>,
    pub oldkey: Option<String>,
}

/// An UPDATE that changed the key is two records with a value, in two partitions perhaps.
#[derive(Debug, PartialEq)]
pub enum Half {
    /// The whole event.
    Whole,
    /// `d` of the old key. It names the new one.
    Ends(Value),
    /// `c` of the new key. It names the old one.
    Begins(Value),
}

/// A record as an event.
#[derive(Debug)]
pub struct Read {
    pub schema: String,
    pub table: String,
    pub oid: i64,
    pub version: i64,
    pub xid: Option<i64>,
    pub commit_time: Option<String>,
    /// Where the row is in the WAL.
    pub wal: u64,
    pub half: Half,
    /// The key the record is to have, as the format writes it; `Null` for none.
    pub key: Value,
    /// The event as the native format has it, or its half.
    pub event: Value,
}

/// One UPDATE of its two halves.
pub fn joined(ends: &Value, begins: &Value) -> Value {
    let mut event = begins.clone();
    event["op"] = "UPDATE".into();
    event["key"] = ends["key"].clone();
    event["before"] = ends["before"].clone();
    event
}

/// What a copy of a record may differ in from the first: when it was written.
pub fn without_clock(value: &[u8]) -> Option<String> {
    let mut value: Value = serde_json::from_slice(value).ok()?;
    let snapshot = value["source"]["snapshot"] != "false";
    for name in ["ts_ms", "ts_us", "ts_ns"] {
        value.as_object_mut()?.remove(name);
        if snapshot {
            value.get_mut("source")?.as_object_mut()?.remove(name);
        }
    }
    Some(value.to_string())
}

/// `prefix`: the name the records are to give the source. `chosen`: the columns that were
/// chosen to key a table whose identity names none.
pub fn read<'a>(
    prefix: &str,
    schemas: &Schemas,
    chosen: impl Fn(&str, &str) -> Option<&'a Vec<String>>,
    headers: &Headers,
    value: &[u8],
) -> Result<Read> {
    let value: Value = serde_json::from_slice(value).context("the value is not JSON")?;
    let header = |name: &str, text: &Option<String>| -> Result<i64> {
        let text = text
            .as_deref()
            .with_context(|| format!("no header {name}"))?;
        text.parse().with_context(|| format!("header {name}"))
    };
    let oid = header("oid", &headers.oid)?;
    let version = header("schema_version", &headers.schema_version)?;
    let schema = schemas
        .get(&(oid, version))
        .with_context(|| format!("the schema version {oid}/{version} is not recorded"))?;

    let source = &value["source"];
    for (name, wanted) in [
        ("connector", "postgresql"),
        ("name", prefix),
        ("schema", &schema.schema),
        ("table", &schema.table),
    ] {
        ensure!(source[name] == wanted, "source.{name} is {}", source[name]);
    }
    let op = value["op"].as_str().context("op")?;
    let snapshot = op == "r";
    ensure!(
        source["snapshot"] == if snapshot { "true" } else { "false" },
        "source.snapshot is {} for {op}",
        source["snapshot"]
    );
    let wal = source["lsn"].as_u64().context("source.lsn")?;
    let sequence = match snapshot {
        true => json!([null, wal.to_string()]),
        false => json!([headers.lsn.to_string(), wal.to_string()]),
    };
    let found: Value = serde_json::from_str(source["sequence"].as_str().context("sequence")?)?;
    ensure!(
        found == sequence,
        "source.sequence is {found}, not {sequence}"
    );
    let (xid, commit_time) = match snapshot {
        true => {
            ensure!(source["txId"].is_null(), "a row of a snapshot with a txId");
            (None, None)
        }
        false => {
            let at = source["ts_us"].as_i64().context("source.ts_us")?;
            let xid = source["txId"].as_i64().context("source.txId")?;
            (Some(xid), Some(format!("{}+00", timestamp(at))))
        }
    };

    let (before, after) = (&value["before"], &value["after"]);
    let sides = match op {
        "c" | "r" => (false, true),
        "u" => (!before.is_null(), true),
        "d" => (true, false),
        "t" => (false, false),
        _ => bail!("op {op}"),
    };
    ensure!(
        (!before.is_null(), !after.is_null()) == sides,
        "{op} with the wrong rows"
    );
    for row in [before, after] {
        if let Some(row) = row.as_object() {
            let known = |name: &String| schema.columns.iter().any(|c| c.name == *name);
            ensure!(
                row.len() == schema.columns.len() && row.keys().all(known),
                "a row whose columns are not those of version {version}"
            );
        } else {
            ensure!(row.is_null(), "a row that is no object");
        }
    }

    let named: Vec<&Column> = match (schema.named(), chosen(&schema.schema, &schema.table)) {
        (true, _) => schema.columns.iter().filter(|c| c.key).collect(),
        (false, Some(names)) => {
            let columns = schema.columns.iter();
            columns.filter(|c| names.contains(&c.name)).collect()
        }
        (false, None) => vec![],
    };
    let other = |text: &Option<String>| -> Result<Option<Value>> {
        let text = text.as_deref();
        text.map(|text| serde_json::from_str(text).context("the other key is not JSON"))
            .transpose()
    };
    let (newkey, oldkey) = (other(&headers.newkey)?, other(&headers.oldkey)?);
    let mut key = Value::Null;
    if op != "t" && !named.is_empty() {
        // The row as it was before the change, if there was one.
        let row = if before.is_null() { after } else { before };
        let mut out = Map::new();
        for column in &named {
            let mut cell = &row[&column.name];
            if let (true, Some(old)) = (unsent(column, cell), &oldkey) {
                cell = &old[&column.name];
            }
            ensure!(
                !unsent(column, cell),
                "the key column {} was not delivered",
                column.name
            );
            out.insert(column.name.clone(), cell.clone());
        }
        key = Value::Object(out);
    }
    let half = match (op, newkey, oldkey) {
        (_, None, None) => Half::Whole,
        ("d", Some(new), None) => Half::Ends(new),
        ("c", None, Some(old)) => Half::Begins(old),
        _ => bail!("{op} that names another key"),
    };
    // The tombstone between the two may be there or not.
    let part = headers.part.as_deref();
    ensure!(
        match half {
            Half::Begins(_) => matches!(part, Some("1" | "2")),
            _ => part.is_none(),
        },
        "{op} as part {part:?} of its event"
    );

    let mut event = json!({
        "v": 2,
        "op": match op {
            "c" => "INSERT",
            "r" => "READ",
            "u" => "UPDATE",
            "d" => "DELETE",
            _ => "TRUNCATE",
        },
        "key": null, "before": null, "after": null,
    });
    if op == "t" {
        event["flags"] = "unknown".into();
    }
    if schema.named() && !key.is_null() {
        let mut out = Map::new();
        for column in &named {
            let cell = &key[&column.name];
            out.insert(column.name.clone(), column.back(cell)?);
        }
        event["key"] = Value::Object(out);
    }
    if !before.is_null() {
        let mut out = Map::new();
        for column in &schema.columns {
            let cell = &before[&column.name];
            if schema.named() {
                ensure!(
                    column.key || cell.is_null(),
                    "the old value of {}, which the source did not send",
                    column.name
                );
            }
            ensure!(!unsent(column, cell), "the old value of {}", column.name);
            out.insert(column.name.clone(), column.back(cell)?);
        }
        if !schema.named() {
            event["before"] = Value::Object(out);
        }
    }
    if !after.is_null() {
        let mut out = Map::new();
        let mut left = vec![];
        for column in &schema.columns {
            let cell = &after[&column.name];
            if unsent(column, cell) {
                left.push(Value::from(column.name.clone()));
            } else {
                out.insert(column.name.clone(), column.back(cell)?);
            }
        }
        event["after"] = Value::Object(out);
        if !left.is_empty() {
            event["unchanged"] = left.into();
        }
    }
    Ok(Read {
        schema: schema.schema.clone(),
        table: schema.table.clone(),
        oid,
        version,
        xid,
        commit_time,
        wal,
        half,
        key,
        event,
    })
}

fn unsent(column: &Column, cell: &Value) -> bool {
    match cell {
        Value::String(text) => match column.oid {
            17 => text == UNSENT_BASE64,
            _ => text == UNSENT,
        },
        Value::Array(cells) => match (column.oid, cells.as_slice()) {
            (1005 | 1007 | 1016, cells) => {
                let codes = cells.iter().map(Value::as_u64);
                codes.eq(UNSENT.bytes().map(|b| Some(u64::from(b))))
            }
            (1001, [one]) => one == UNSENT_BASE64,
            (2951, [one]) => one == UNSENT_UUID,
            (_, [one]) => one == UNSENT,
            _ => false,
        },
        _ => false,
    }
}

impl Column {
    /// The value as the native format has it: numbers and booleans as they are, everything
    /// else as the server's text.
    fn back(&self, cell: &Value) -> Result<Value> {
        let element = match self.oid {
            1182 => 1082,
            1183 => 1083,
            1115 => 1114,
            1185 => 1184,
            1187 => 1186,
            1001 => 17,
            1231 => 1700,
            _ => 0,
        };
        Ok(match cell {
            Value::Null => Value::Null,
            Value::Array(cells) => {
                let mut out = String::from("{");
                for (n, cell) in cells.iter().enumerate() {
                    if n > 0 {
                        out.push(',');
                    }
                    match cell {
                        Value::Null => out.push_str("NULL"),
                        Value::Bool(b) => out.push(if *b { 't' } else { 'f' }),
                        cell => out.push_str(&quoted(&text(element, self.type_mod, cell)?)),
                    }
                }
                out.push('}');
                out.into()
            }
            _ => match self.oid {
                17 | 1082 | 1083 | 1114 | 1184 | 1186 | 1700 => {
                    let text = text(self.oid, self.type_mod, cell);
                    text.with_context(|| format!("the value of {}: {cell}", self.name))?
                        .into()
                }
                // The one number `jsonb` does not keep; the native format has it as text.
                700 | 701
                    if cell
                        .as_f64()
                        .is_some_and(|n| n == 0.0 && n.is_sign_negative()) =>
                {
                    "-0".into()
                }
                _ => cell.clone(),
            },
        })
    }
}

/// An element of an array as the server prints it.
fn quoted(text: &str) -> String {
    let plain = !text.is_empty()
        && !text.eq_ignore_ascii_case("null")
        && !text.chars().any(|c| {
            matches!(c, '"' | '\\' | '{' | '}' | ',') || c.is_ascii_whitespace() || c == '\x0b'
        });
    if plain {
        return text.into();
    }
    format!("\"{}\"", text.replace('\\', "\\\\").replace('"', "\\\""))
}

/// The server's text of a value of a built-in type; 0: of one that is written as its text.
fn text(oid: i64, type_mod: i64, cell: &Value) -> Result<String> {
    let number = || cell.as_i64().context("not an integer");
    let string = || cell.as_str().context("not a string");
    // Up to three digits of a second are kept in milliseconds.
    let unit = if (0..=3).contains(&type_mod) {
        1_000
    } else {
        1
    };
    Ok(match oid {
        1700 => match string()? {
            "NAN" => "NaN",
            "POSITIVE_INFINITY" => "Infinity",
            "NEGATIVE_INFINITY" => "-Infinity",
            text => text,
        }
        .into(),
        1082 => match number()? {
            2_146_033_979 => "infinity".into(),
            -2_147_472_691 => "-infinity".into(),
            days => {
                let (date, bc) = date(days);
                format!("{date}{bc}")
            }
        },
        1083 => clock(number()? * unit),
        1114 => match number()? {
            i64::MAX => "infinity".into(),
            i64::MIN => "-infinity".into(),
            at => timestamp(at.checked_mul(unit).context("too large")?),
        },
        1184 => zoned(string()?).context("not a time in UTC")?,
        1186 => interval(string()?).context("not an interval")?,
        17 => {
            let bytes = base64(string()?).context("not base64")?;
            let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
            format!("\\x{hex}")
        }
        _ => match cell {
            Value::String(text) => text.clone(),
            cell => cell.to_string(),
        },
    })
}

/// The day so many days after 1970-01-01, and ` BC` for a year before 1.
fn date(days: i64) -> (String, &'static str) {
    // Whole cycles of 400 years first, then year by year and month by month.
    let mut year = 1970 + days.div_euclid(146_097) * 400;
    let mut left = days.rem_euclid(146_097);
    let leap = |year: i64| year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    loop {
        let length = if leap(year) { 366 } else { 365 };
        if left < length {
            break;
        }
        left -= length;
        year += 1;
    }
    let february = if leap(year) { 29 } else { 28 };
    let mut month = 1;
    for length in [31, february, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31] {
        if left < length {
            break;
        }
        left -= length;
        month += 1;
    }
    let (year, bc) = if year < 1 {
        (1 - year, " BC")
    } else {
        (year, "")
    };
    (format!("{year:04}-{month:02}-{:02}", left + 1), bc)
}

/// `HH:MM:SS[.ffffff]` without zeros at the end.
fn clock(micros: i64) -> String {
    let seconds = micros / 1_000_000;
    let mut out = format!(
        "{:02}:{:02}:{:02}",
        seconds / 3_600,
        seconds / 60 % 60,
        seconds % 60
    );
    let fraction = format!("{:06}", micros % 1_000_000);
    let fraction = fraction.trim_end_matches('0');
    if !fraction.is_empty() {
        out.push('.');
        out.push_str(fraction);
    }
    out
}

fn timestamp(micros: i64) -> String {
    let (date, bc) = date(micros.div_euclid(DAY));
    format!("{date} {}{bc}", clock(micros.rem_euclid(DAY)))
}

/// `2026-12-27T01:11:12.120Z` as `2026-12-27 01:11:12.12+00`.
fn zoned(text: &str) -> Option<String> {
    if matches!(text, "infinity" | "-infinity") {
        return Some(text.into());
    }
    let (date, clock) = text.strip_suffix('Z')?.split_once('T')?;
    let clock = match clock.contains('.') {
        true => clock.trim_end_matches('0').trim_end_matches('.'),
        false => clock,
    };
    // The year before the year 1 is 0000, the one before it -0001.
    let (sign, digits) = match date.as_bytes().first()? {
        b'-' => (-1, &date[1..]),
        b'+' => (1, &date[1..]),
        _ => (1, date),
    };
    let (year, rest) = digits.split_once('-')?;
    let year = sign * year.parse::<i64>().ok()?;
    Some(if year < 1 {
        format!("{:04}-{rest} {clock}+00 BC", 1 - year)
    } else {
        format!("{year:04}-{rest} {clock}+00")
    })
}

/// `P1Y2M3DT4H5M6.7S` as `1 year 2 mons 3 days 04:05:06.7`.
fn interval(text: &str) -> Option<String> {
    if matches!(text, "infinity" | "-infinity") {
        return Some(text.into());
    }
    let (date, time) = text.strip_prefix('P')?.split_once('T')?;
    let parts = |text: &str, units: [char; 3]| -> Option<[String; 3]> {
        let mut rest = text;
        let mut out = [const { String::new() }; 3];
        for (part, unit) in out.iter_mut().zip(units) {
            let (number, after) = rest.split_once(unit)?;
            *part = number.into();
            rest = after;
        }
        rest.is_empty().then_some(out)
    };
    let mut out = String::new();
    let mut negative = false;
    for (number, unit) in parts(date, ['Y', 'M', 'D'])?
        .iter()
        .zip(["year", "mon", "day"])
    {
        let number: i64 = number.parse().ok()?;
        if number == 0 {
            continue;
        }
        let space = if out.is_empty() { "" } else { " " };
        let plus = if negative && number > 0 { "+" } else { "" };
        let s = if number == 1 { "" } else { "s" };
        out.push_str(&format!("{space}{plus}{number} {unit}{s}"));
        negative = number < 0;
    }
    let [hours, minutes, seconds] = parts(time, ['H', 'M', 'S'])?;
    let below = [&hours, &minutes, &seconds]
        .iter()
        .any(|n| n.starts_with('-'));
    let bare = |n: &str| n.trim_start_matches('-').to_owned();
    let (hours, minutes) = (bare(&hours), bare(&minutes));
    let (hours, minutes): (u64, u64) = (hours.parse().ok()?, minutes.parse().ok()?);
    let seconds = bare(&seconds);
    let (whole, fraction) = seconds.split_once('.').unwrap_or((&seconds, ""));
    let whole: u64 = whole.parse().ok()?;
    let fraction = fraction.trim_end_matches('0');
    if out.is_empty() || hours + minutes + whole > 0 || !fraction.is_empty() {
        let space = if out.is_empty() { "" } else { " " };
        let sign = match (below, negative) {
            (true, _) => "-",
            (false, true) => "+",
            (false, false) => "",
        };
        out.push_str(&format!("{space}{sign}{hours:02}:{minutes:02}:{whole:02}"));
        if !fraction.is_empty() {
            out.push('.');
            out.push_str(fraction);
        }
    }
    Some(out)
}

fn base64(text: &str) -> Option<Vec<u8>> {
    let mut out = vec![];
    let digits = text.trim_end_matches('=');
    if text.len() % 4 != 0 || text.len() - digits.len() > 2 {
        return None;
    }
    let (mut bits, mut held) = (0u32, 0);
    for c in digits.bytes() {
        let digit = match c {
            b'A'..=b'Z' => c - b'A',
            b'a'..=b'z' => c - b'a' + 26,
            b'0'..=b'9' => c - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return None,
        };
        bits = bits << 6 | u32::from(digit);
        held += 6;
        if held >= 8 {
            held -= 8;
            out.push((bits >> held) as u8);
            bits &= (1 << held) - 1;
        }
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn column(name: &str, oid: i64, type_mod: i64, key: bool) -> Column {
        Column {
            name: name.into(),
            oid,
            type_mod,
            key,
        }
    }

    #[test]
    fn values_become_the_servers_text_again() {
        for (oid, type_mod, record, native) in [
            (20, -1, json!(5), json!(5)),
            (701, -1, json!("NaN"), json!("NaN")),
            (701, -1, json!(-0.0), json!("-0")),
            (701, -1, json!(0.0), json!(0.0)),
            (1700, -1, json!("NAN"), json!("NaN")),
            (1700, -1, json!("1.50"), json!("1.50")),
            (1082, -1, json!(0), json!("1970-01-01")),
            (1082, -1, json!(20_814), json!("2026-12-27")),
            (1082, -1, json!(-1), json!("1969-12-31")),
            (1082, -1, json!(-735_160), json!("0044-03-15 BC")),
            (1082, -1, json!(2_932_896), json!("9999-12-31")),
            (1082, -1, json!(2_146_033_979), json!("infinity")),
            (1083, -1, json!(86_400_000_000i64), json!("24:00:00")),
            (1083, 0, json!(36_672_000), json!("10:11:12")),
            (1114, -1, json!(i64::MAX), json!("infinity")),
            (1114, 1, json!(-100), json!("1969-12-31 23:59:59.9")),
            (
                1114,
                -1,
                json!(1_798_366_272_123_456i64),
                json!("2026-12-27 10:11:12.123456"),
            ),
            (
                1184,
                -1,
                json!("2026-12-27T01:11:12.120000Z"),
                json!("2026-12-27 01:11:12.12+00"),
            ),
            (
                1184,
                0,
                json!("2026-12-27T01:11:10Z"),
                json!("2026-12-27 01:11:10+00"),
            ),
            (
                1184,
                3,
                json!("0000-01-01T00:00:00.000Z"),
                json!("0001-01-01 00:00:00+00 BC"),
            ),
            (
                1184,
                3,
                json!("+10000-01-01T00:00:00.000Z"),
                json!("10000-01-01 00:00:00+00"),
            ),
            (
                1186,
                -1,
                json!("P1Y2M3DT4H5M6.789S"),
                json!("1 year 2 mons 3 days 04:05:06.789"),
            ),
            (1186, -1, json!("P0Y0M-1DT0H0M0S"), json!("-1 days")),
            (1186, -1, json!("P0Y0M0DT0H0M0S"), json!("00:00:00")),
            (1186, -1, json!("P0Y0M0DT0H0M-0.5S"), json!("-00:00:00.5")),
            (
                1186,
                -1,
                json!("P100Y0M-5DT0H0M1S"),
                json!("100 years -5 days +00:00:01"),
            ),
            (17, -1, json!(""), json!("\\x")),
            (17, -1, json!("AP8="), json!("\\x00ff")),
            (17, -1, json!("3q2+7w=="), json!("\\xdeadbeef")),
            (1007, -1, json!([1, null, 3]), json!("{1,NULL,3}")),
            (
                1009,
                -1,
                json!(["a b", "", "null", "q\"\\"]),
                json!(r#"{"a b","","null","q\"\\"}"#),
            ),
            (1182, -1, json!([0]), json!("{1970-01-01}")),
            // More than one dimension: the server's text already.
            (1007, -1, json!("{{1,2},{3,4}}"), json!("{{1,2},{3,4}}")),
            (16_500, -1, json!("happy"), json!("happy")),
        ] {
            let back = column("a", oid, type_mod, false).back(&record);
            assert_eq!(back.unwrap(), native, "{oid} {record}");
        }
        assert!(column("a", 1082, -1, false).back(&json!("x")).is_err());
        assert!(column("a", 17, -1, false).back(&json!("AP8")).is_err());
    }

    #[test]
    fn a_value_that_was_not_sent_is_known_by_its_type() {
        let codes: Vec<u8> = UNSENT.bytes().collect();
        for (oid, cell) in [
            (25, json!(UNSENT)),
            (17, json!(UNSENT_BASE64)),
            (1009, json!([UNSENT])),
            (1007, json!(codes)),
            (2951, json!([UNSENT_UUID])),
        ] {
            assert!(unsent(&column("a", oid, -1, false), &cell), "{oid}");
        }
        assert!(!unsent(&column("a", 17, -1, false), &json!(UNSENT)));
        assert!(!unsent(&column("a", 1007, -1, false), &json!([95])));
    }

    fn schemas(identity: &str) -> Schemas {
        let value = json!({"schema": "public", "table": "items", "replica_identity": identity,
            "columns": [
                {"name": "id", "type": "int8", "type_oid": 20, "type_mod": -1, "key": identity == "d"},
                {"name": "memo", "type": "text", "type_oid": 25, "type_mod": -1, "key": false}]});
        Schemas::from([((7, 1), Schema::read(&value).unwrap())])
    }

    fn headers() -> Headers {
        Headers {
            lsn: 100,
            oid: Some("7".into()),
            schema_version: Some("1".into()),
            ..Headers::default()
        }
    }

    fn record(op: &str, before: Value, after: Value) -> Vec<u8> {
        json!({"before": before, "after": after, "op": op, "transaction": null, "ts_ms": 1,
            "ts_us": 1, "ts_ns": 1, "source": {"connector": "postgresql", "name": "shop",
            "ts_ms": 0, "ts_us": 1_500_000, "ts_ns": 0, "snapshot": "false", "db": "d",
            "sequence": "[\"100\",\"90\"]", "schema": "public", "table": "items", "txId": 9,
            "lsn": 90, "xmin": null}})
        .to_string()
        .into_bytes()
    }

    fn back(identity: &str, headers: &Headers, value: &[u8]) -> Result<Read> {
        let columns = vec!["id".to_owned()];
        let chosen = |_: &str, _: &str| (identity == "f").then_some(&columns);
        read("shop", &schemas(identity), chosen, headers, value)
    }

    #[test]
    fn a_record_is_the_event_it_was_made_from() {
        let update = record("u", Value::Null, json!({"id": 1, "memo": UNSENT}));
        let read = back("d", &headers(), &update).unwrap();
        assert_eq!(
            read.event,
            json!({"v": 2, "op": "UPDATE", "key": {"id": 1}, "before": null,
                "after": {"id": 1}, "unchanged": ["memo"]})
        );
        assert_eq!(
            (read.xid, read.wal, &read.half),
            (Some(9), 90, &Half::Whole)
        );
        assert_eq!(
            read.commit_time.as_deref(),
            Some("1970-01-01 00:00:01.5+00")
        );
        assert_eq!(read.key, json!({"id": 1}));

        // The whole old row: the key is chosen, and the event does not have it.
        let delete = record("d", json!({"id": 1, "memo": "x"}), Value::Null);
        let read = back("f", &headers(), &delete).unwrap();
        assert_eq!(
            read.event,
            json!({"v": 2, "op": "DELETE", "key": null, "before": {"id": 1, "memo": "x"}, "after": null})
        );
        assert_eq!(read.key, json!({"id": 1}));
    }

    #[test]
    fn a_change_of_the_key_is_one_update() {
        let ends = Headers {
            newkey: Some(r#"{"id":2}"#.into()),
            ..headers()
        };
        let begins = Headers {
            oldkey: Some(r#"{"id":1}"#.into()),
            part: Some("2".into()),
            ..headers()
        };
        let d = record("d", json!({"id": 1, "memo": null}), Value::Null);
        let c = record("c", Value::Null, json!({"id": 2, "memo": UNSENT}));
        let (d, c) = (
            back("d", &ends, &d).unwrap(),
            back("d", &begins, &c).unwrap(),
        );
        assert_eq!(d.half, Half::Ends(json!({"id": 2})));
        assert_eq!(c.half, Half::Begins(json!({"id": 1})));
        assert_eq!(
            joined(&d.event, &c.event),
            json!({"v": 2, "op": "UPDATE", "key": {"id": 1}, "before": null, "after": {"id": 2},
                "unchanged": ["memo"]})
        );
    }

    #[test]
    fn a_record_that_is_not_right_is_refused() {
        let good = json!({"id": 1, "memo": "x"});
        let whole = record("c", Value::Null, good.clone());
        assert!(back("d", &headers(), &whole).is_ok());
        for wrong in [
            // Another version, another commit, a part that no INSERT has.
            Headers {
                schema_version: Some("2".into()),
                ..headers()
            },
            Headers {
                lsn: 101,
                ..headers()
            },
            Headers {
                part: Some("1".into()),
                ..headers()
            },
            Headers {
                oid: None,
                ..headers()
            },
        ] {
            assert!(back("d", &wrong, &whole).is_err(), "{wrong:?}");
        }
        for wrong in [
            record("c", Value::Null, json!({"id": 1})),
            record("c", Value::Null, json!({"id": 1, "other": 1})),
            record("c", good.clone(), good.clone()),
            record("x", Value::Null, good.clone()),
            // The server does not send this with the identity DEFAULT.
            record("d", good, Value::Null),
        ] {
            assert!(back("d", &headers(), &wrong).is_err());
        }
    }

    #[test]
    fn a_copy_may_have_been_written_at_another_time() {
        let one = record("c", Value::Null, json!({"id": 1, "memo": "x"}));
        let text = String::from_utf8(one.clone()).unwrap();
        let later = text.replace("\"ts_ms\":1,", "\"ts_ms\":2,");
        let other = text.replace("\"memo\":\"x\"", "\"memo\":\"y\"");
        assert_eq!(without_clock(&one), without_clock(later.as_bytes()));
        assert_ne!(without_clock(&one), without_clock(other.as_bytes()));
    }
}
