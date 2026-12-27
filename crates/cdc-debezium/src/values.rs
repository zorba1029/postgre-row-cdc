//! A value of a row as Debezium's PostgreSQL connector writes it, with the settings of
//! notes/v1.0-spec.md 3.1. What the rules are was read from the records it writes
//! (experiments/v10-precheck/q1-debezium-records), not from its documentation.
//!
//! The text that comes in is the server's, in the session the source opens: ISO dates, UTC,
//! `intervalstyle=postgres`, `bytea_output=hex`. A text a rule does not understand is written
//! as it is: a consumer sees the server's own value instead of none.
use cdc_core::{Column, Value};

/// What stands for a TOAST value the server did not send.
const UNAVAILABLE: &str = "__debezium_unavailable_value";

const DAY: i64 = 86_400_000_000;

/// How a type is written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Bool,
    Number,
    Decimal,
    Money,
    Date,
    Time,
    TimeTz,
    Timestamp,
    TimestampTz,
    Interval,
    Bytes,
    /// `bit(n)`: a boolean if it is one bit.
    Flag,
    Bit,
    Point,
    Text,
}

/// The kind of a built-in type, and whether it is an array of it.
fn kind(oid: u32) -> (Kind, bool) {
    use Kind::*;
    match oid {
        16 => (Bool, false),
        20 | 21 | 23 | 26 | 700 | 701 => (Number, false),
        1700 => (Decimal, false),
        790 => (Money, false),
        1082 => (Date, false),
        1083 => (Time, false),
        1266 => (TimeTz, false),
        1114 => (Timestamp, false),
        1184 => (TimestampTz, false),
        1186 => (Interval, false),
        17 => (Bytes, false),
        1560 => (Flag, false),
        1562 => (Bit, false),
        600 => (Point, false),
        1000 => (Bool, true),
        1005 | 1007 | 1016 | 1021 | 1022 | 1028 => (Number, true),
        1231 => (Decimal, true),
        791 => (Money, true),
        1182 => (Date, true),
        1183 => (Time, true),
        1270 => (TimeTz, true),
        1115 => (Timestamp, true),
        1185 => (TimestampTz, true),
        1187 => (Interval, true),
        1001 => (Bytes, true),
        1561 => (Flag, true),
        1563 => (Bit, true),
        1017 => (Point, true),
        // text, varchar, bpchar, name, uuid, json, jsonb, xml, inet, cidr, macaddr, macaddr8
        1009 | 1015 | 1014 | 1003 | 2951 | 199 | 3807 | 143 | 1041 | 651 | 1040 | 775 => {
            (Text, true)
        }
        _ => (Text, false),
    }
}

fn own_array(column: &Column) -> bool {
    let name = &column.type_name;
    let name = name
        .rsplit_once('.')
        .map_or(name.as_str(), |(_, name)| name);
    column.type_oid >= 16_384 && name.starts_with('_')
}

/// Appends a JSON string.
pub(crate) fn quote(out: &mut String, text: &str) {
    out.push_str(&serde_json::Value::from(text).to_string());
}

/// Appends the value of a column.
pub(crate) fn value(out: &mut String, column: &Column, value: &Value) {
    let (kind, array) = match kind(column.type_oid) {
        // An array of a type that is not built in (an enum, a domain) has the name of its
        // element after an underscore.
        (Kind::Text, false) if own_array(column) => (Kind::Text, true),
        kind => kind,
    };
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Int(n) => out.push_str(&n.to_string()),
        Value::Float(n) => out.push_str(&serde_json::Value::from(*n).to_string()),
        Value::Unchanged => match (kind, array) {
            (Kind::Bytes, false) => quote(out, &base64(UNAVAILABLE.as_bytes())),
            // The same text as elements of the array's type: Debezium turns its bytes into
            // numbers, and makes a UUID of it.
            (_, true) => {
                out.push('[');
                match (kind, column.type_oid) {
                    (Kind::Bytes, _) => quote(out, &base64(UNAVAILABLE.as_bytes())),
                    (_, 1005 | 1007 | 1016) => {
                        let codes: Vec<String> =
                            UNAVAILABLE.bytes().map(|b| b.to_string()).collect();
                        out.push_str(&codes.join(","));
                    }
                    (_, 2951) => quote(out, "b68a35a7-17ad-35b3-af2a-ae46edb4545a"),
                    _ => quote(out, UNAVAILABLE),
                }
                out.push(']');
            }
            _ => quote(out, UNAVAILABLE),
        },
        Value::Text(text) if array => match elements(text) {
            Some(elements) => {
                out.push('[');
                for (n, element) in elements.iter().enumerate() {
                    if n > 0 {
                        out.push(',');
                    }
                    match element {
                        Some(text) => scalar(out, kind, column.type_mod, text),
                        None => out.push_str("null"),
                    }
                }
                out.push(']');
            }
            None => quote(out, text),
        },
        Value::Text(text) => scalar(out, kind, column.type_mod, text),
    }
}

fn scalar(out: &mut String, kind: Kind, type_mod: i32, text: &str) {
    if written(out, kind, type_mod, text).is_none() {
        quote(out, text);
    }
}

/// `None`, and nothing is written: the text is not of the form that is expected.
fn written(out: &mut String, kind: Kind, type_mod: i32, text: &str) -> Option<()> {
    // Digits of a second's fraction the column keeps.
    let precision = if (0..=6).contains(&type_mod) {
        type_mod as u32
    } else {
        6
    };
    // The unit follows the column: with up to three digits milliseconds.
    let unit = if precision <= 3 { 1_000 } else { 1 };
    match kind {
        Kind::Bool => out.push_str(match text {
            "t" => "true",
            "f" => "false",
            _ => return None,
        }),
        Kind::Number => {
            let number: serde_json::Number = match text {
                "-0" => serde_json::Number::from_f64(-0.0)?,
                _ => match text.parse::<i64>() {
                    Ok(n) => n.into(),
                    Err(_) => serde_json::Number::from_f64(text.parse().ok()?)?,
                },
            };
            out.push_str(&number.to_string());
        }
        Kind::Decimal => quote(
            out,
            match text {
                "NaN" => "NAN",
                "Infinity" => "POSITIVE_INFINITY",
                "-Infinity" => "NEGATIVE_INFINITY",
                _ => text,
            },
        ),
        Kind::Money => quote(out, &money(text)?),
        Kind::Date => {
            let days = match text {
                "infinity" => 2_146_033_979,
                "-infinity" => -2_147_472_691,
                _ => days(text)?,
            };
            out.push_str(&days.to_string());
        }
        Kind::Time => out.push_str(&(time(text)? / unit).to_string()),
        Kind::Timestamp => {
            let at = match text {
                "infinity" => i64::MAX,
                "-infinity" => i64::MIN,
                _ => timestamp(text)?.div_euclid(unit),
            };
            out.push_str(&at.to_string());
        }
        Kind::TimestampTz => match text {
            "infinity" | "-infinity" => quote(out, text),
            _ => {
                let (text, era) = era(text);
                let at = timestamp(text.strip_suffix("+00")?)?;
                // The year before 1 is the year 0 here, 1 BC to the server.
                let at = if era { before_christ(text)? } else { at };
                quote(out, &utc(at, precision));
            }
        },
        Kind::TimeTz => quote(out, &time_tz(text)?),
        Kind::Interval => quote(out, &interval(text)?),
        Kind::Bytes => quote(out, &base64(&hex(text.strip_prefix("\\x")?)?)),
        Kind::Flag if type_mod == 1 => out.push_str(match text {
            "1" => "true",
            "0" => "false",
            _ => return None,
        }),
        Kind::Flag | Kind::Bit => quote(out, &base64(&bits(text)?)),
        Kind::Point => {
            let (x, y) = text.strip_prefix('(')?.strip_suffix(')')?.split_once(',')?;
            let (x, y): (f64, f64) = (x.parse().ok()?, y.parse().ok()?);
            // WKB: little endian, the type 1 (a point), the coordinates.
            let mut wkb = vec![1, 1, 0, 0, 0];
            wkb.extend(x.to_le_bytes());
            wkb.extend(y.to_le_bytes());
            let number = |n: f64| serde_json::Number::from_f64(n).map(|n| n.to_string());
            let (x, y) = (number(x)?, number(y)?);
            out.push_str(&format!(r#"{{"x":{x},"y":{y},"wkb":"#));
            quote(out, &base64(&wkb));
            out.push_str(r#","srid":null}"#);
        }
        Kind::Text => quote(out, text),
    }
    Some(())
}

/// `$1,234.50` as `1234.50`; only of a locale that writes money like that.
fn money(text: &str) -> Option<String> {
    let (sign, amount) = match text.strip_prefix('-') {
        Some(amount) => ("-", amount),
        None => ("", text),
    };
    let amount = amount.strip_prefix('$')?.replace(',', "");
    let number = amount.chars().all(|c| c.is_ascii_digit() || c == '.');
    (number && !amount.is_empty()).then(|| format!("{sign}{amount}"))
}

/// The text without `BC`, and whether it was there.
fn era(text: &str) -> (&str, bool) {
    match text.strip_suffix(" BC") {
        Some(text) => (text, true),
        None => (text, false),
    }
}

/// Days from 1970-01-01 to a day of the proleptic Gregorian calendar, with a year 0.
fn days_of(year: i64, month: i64, day: i64) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let of_era = year.rem_euclid(400);
    let of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    era * 146_097 + of_era * 365 + of_era / 4 - of_era / 100 + of_year - 719_468
}

/// The day of `days_of`.
fn date_of(days: i64) -> (i64, i64, i64) {
    let days = days + 719_468;
    let era = days.div_euclid(146_097);
    let of_era = days.rem_euclid(146_097);
    let year = (of_era - of_era / 1_460 + of_era / 36_524 - of_era / 146_096) / 365;
    let of_year = of_era - (365 * year + year / 4 - year / 100);
    let month = (5 * of_year + 2) / 153;
    let day = of_year - (153 * month + 2) / 5 + 1;
    let month = if month < 10 { month + 3 } else { month - 9 };
    let year = year + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

fn days(text: &str) -> Option<i64> {
    let (text, bc) = era(text);
    let mut parts = text.splitn(3, '-').map(|part| part.parse::<i64>().ok());
    let (year, month, day) = (parts.next()??, parts.next()??, parts.next()??);
    Some(days_of(if bc { 1 - year } else { year }, month, day))
}

/// `HH:MM[:SS[.ffffff]]` in microseconds.
fn time(text: &str) -> Option<i64> {
    let mut parts = text.splitn(3, ':');
    let hours: i64 = parts.next()?.parse().ok()?;
    let minutes: i64 = parts.next()?.parse().ok()?;
    let (seconds, fraction) = match parts.next() {
        None => ("0", ""),
        Some(seconds) => seconds.split_once('.').unwrap_or((seconds, "")),
    };
    let seconds: i64 = seconds.parse().ok()?;
    if fraction.len() > 6 || !fraction.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let micros: i64 = format!("{fraction:0<6}").parse().ok()?;
    Some(((hours * 60 + minutes) * 60 + seconds) * 1_000_000 + micros)
}

/// `YYYY-MM-DD HH:MM:SS[.ffffff][ BC]` in microseconds since 1970.
fn timestamp(text: &str) -> Option<i64> {
    let (text, bc) = era(text);
    let (date, clock) = text.split_once(' ')?;
    let days = match bc {
        true => days(&format!("{date} BC"))?,
        false => days(date)?,
    };
    days.checked_mul(DAY)?.checked_add(time(clock)?)
}

/// `timestamp` of a `timestamptz` before the year 1, whose ` BC` was taken off.
fn before_christ(text: &str) -> Option<i64> {
    timestamp(&format!("{} BC", text.strip_suffix("+00")?))
}

/// `2026-12-27T01:11:12.123456Z`, with as many digits as the column keeps.
fn utc(at: i64, precision: u32) -> String {
    let (year, month, day) = date_of(at.div_euclid(DAY));
    let clock = at.rem_euclid(DAY);
    let (seconds, micros) = (clock / 1_000_000, clock % 1_000_000);
    let year = match year {
        // Java's form: four digits, a sign before a year that has more.
        10_000.. => format!("+{year}"),
        0.. => format!("{year:04}"),
        _ => format!("-{:04}", -year),
    };
    let mut text = format!(
        "{year}-{month:02}-{day:02}T{:02}:{:02}:{:02}",
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60
    );
    if precision > 0 {
        text.push('.');
        text.push_str(&format!("{micros:06}")[..precision as usize]);
    }
    text.push('Z');
    text
}

/// `10:11:12.5+09` as `01:11:12.5Z`.
fn time_tz(text: &str) -> Option<String> {
    let at = text.rfind(['+', '-'])?;
    let (clock, zone) = text.split_at(at);
    let mut offset = 0;
    for (n, part) in zone[1..].split(':').enumerate() {
        let part: i64 = part.parse().ok()?;
        offset += part * [3_600_000_000, 60_000_000, 1_000_000].get(n)?;
    }
    if zone.starts_with('-') {
        offset = -offset;
    }
    let clock = match time(clock)? {
        // The end of a day stays the end of a day.
        DAY if offset == 0 => DAY,
        clock => (clock - offset).rem_euclid(DAY),
    };
    let (seconds, micros) = (clock / 1_000_000, clock % 1_000_000);
    let mut text = format!(
        "{:02}:{:02}:{:02}",
        seconds / 3600,
        seconds / 60 % 60,
        seconds % 60
    );
    if micros > 0 {
        text.push('.');
        text.push_str(format!("{micros:06}").trim_end_matches('0'));
    }
    text.push('Z');
    Some(text)
}

/// `1 year 2 mons 3 days 04:05:06.7` as `P1Y2M3DT4H5M6.7S`.
fn interval(text: &str) -> Option<String> {
    let (mut years, mut months, mut days, mut clock) = (0i64, 0i64, 0i64, 0i64);
    let mut words = text.split(' ');
    while let Some(word) = words.next() {
        if word.contains(':') {
            let (negative, word) = match word.strip_prefix('-') {
                Some(word) => (true, word),
                None => (false, word.strip_prefix('+').unwrap_or(word)),
            };
            clock = time(word)?;
            if negative {
                clock = -clock;
            }
            continue;
        }
        let number: i64 = word.parse().ok()?;
        match words.next()? {
            "year" | "years" => years = number,
            "mon" | "mons" => months = number,
            "day" | "days" => days = number,
            _ => return None,
        }
    }
    let (seconds, micros) = (clock / 1_000_000, clock % 1_000_000);
    let mut second = (seconds % 60).to_string();
    if micros != 0 {
        if clock < 0 && seconds % 60 == 0 {
            second.insert(0, '-');
        }
        second.push('.');
        second.push_str(format!("{:06}", micros.abs()).trim_end_matches('0'));
    }
    Some(format!(
        "P{years}Y{months}M{days}DT{}H{}M{second}S",
        seconds / 3600,
        seconds / 60 % 60
    ))
}

/// The bits as a number, its bytes in little endian order, without zeros at the end.
fn bits(text: &str) -> Option<Vec<u8>> {
    let mut bytes = vec![0u8; text.len().div_ceil(8)];
    for (n, bit) in text.bytes().rev().enumerate() {
        match bit {
            b'1' => bytes[n / 8] |= 1 << (n % 8),
            b'0' => {}
            _ => return None,
        }
    }
    while bytes.last() == Some(&0) {
        bytes.pop();
    }
    Some(bytes)
}

fn hex(text: &str) -> Option<Vec<u8>> {
    let digit = |b: u8| (b as char).to_digit(16).map(|d| d as u8);
    let (pairs, rest) = text.as_bytes().as_chunks::<2>();
    if !rest.is_empty() {
        return None;
    }
    pairs
        .iter()
        .map(|[high, low]| Some(digit(*high)? << 4 | digit(*low)?))
        .collect()
}

fn base64(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut text = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let group = chunk
            .iter()
            .chain([0, 0].iter())
            .take(3)
            .fold(0u32, |group, byte| group << 8 | u32::from(*byte));
        for n in 0..4 {
            match n <= chunk.len() {
                true => text.push(DIGITS[(group >> (18 - 6 * n) & 63) as usize] as char),
                false => text.push('='),
            }
        }
    }
    text
}

/// The elements of an array of one dimension; `None` for one of several, whose elements
/// Debezium loses, and for a text that is no array.
fn elements(text: &str) -> Option<Vec<Option<String>>> {
    // `[2:4]={...}`: where the numbering starts is not told.
    let text = match text.starts_with('[') {
        true => text.split_once('=')?.1,
        false => text,
    };
    let mut rest = text.strip_prefix('{')?.strip_suffix('}')?.chars();
    let mut elements = vec![];
    if rest.as_str().is_empty() {
        return Some(elements);
    }
    loop {
        let (mut element, mut quoted, mut more) = (String::new(), false, false);
        while let Some(c) = rest.next() {
            match c {
                '"' => {
                    quoted = true;
                    loop {
                        match rest.next()? {
                            '"' => break,
                            '\\' => element.push(rest.next()?),
                            c => element.push(c),
                        }
                    }
                }
                '{' => return None,
                ',' => {
                    more = true;
                    break;
                }
                '\\' => element.push(rest.next()?),
                c => element.push(c),
            }
        }
        elements.push((quoted || element != "NULL").then_some(element));
        if !more {
            return Some(elements);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn of(type_oid: u32, type_mod: i32, text: &str) -> String {
        let column = Column {
            name: "a".into(),
            type_oid,
            type_name: String::new(),
            type_mod,
            is_key: false,
        };
        let mut out = String::new();
        value(&mut out, &column, &Value::Text(text.into()));
        out
    }

    /// The expected values are those of `records.txt`.
    #[test]
    fn values_are_written_as_debezium_writes_them() {
        for (oid, type_mod, text, expected) in [
            (1700, -1, "1.50", r#""1.50""#),
            (1700, -1, "NaN", r#""NAN""#),
            (1700, -1, "Infinity", r#""POSITIVE_INFINITY""#),
            (790, -1, "$1,234.50", r#""1234.50""#),
            (790, -1, "1.234,50 €", r#""1.234,50 €""#),
            (700, -1, "NaN", r#""NaN""#),
            (1082, -1, "2026-12-27", "20814"),
            (1082, -1, "infinity", "2146033979"),
            (1082, -1, "-infinity", "-2147472691"),
            (1082, -1, "0044-03-15 BC", "-735160"),
            (1082, -1, "1969-12-31", "-1"),
            (1082, -1, "1500-02-28", "-171606"),
            (1083, -1, "10:11:12.123456", "36672123456"),
            (1083, 3, "10:11:12.123", "36672123"),
            (1083, -1, "24:00:00", "86400000000"),
            (1083, 3, "00:00:00.01", "10"),
            (1266, -1, "10:11:12.5+09", r#""01:11:12.5Z""#),
            (1266, -1, "23:00:00-05", r#""04:00:00Z""#),
            (1266, -1, "10:11:12.123456+05:30", r#""04:41:12.123456Z""#),
            (1114, -1, "2026-12-27 10:11:12.123456", "1798366272123456"),
            (1114, 0, "2026-12-27 10:11:12", "1798366272000"),
            (1114, 3, "2026-12-27 10:11:12.123", "1798366272123"),
            (1114, -1, "infinity", "9223372036854775807"),
            (1114, -1, "-infinity", "-9223372036854775808"),
            (1114, -1, "0044-03-15 12:00:00 BC", "-63517780800000000"),
            (1114, -1, "1500-02-28 00:00:00.000001", "-14826758399999999"),
            (
                1184,
                -1,
                "2026-12-27 01:11:12.123456+00",
                r#""2026-12-27T01:11:12.123456Z""#,
            ),
            (
                1184,
                -1,
                "2026-12-27 00:00:00+00",
                r#""2026-12-27T00:00:00.000000Z""#,
            ),
            (
                1184,
                0,
                "2026-12-27 01:11:12+00",
                r#""2026-12-27T01:11:12Z""#,
            ),
            (
                1184,
                -1,
                "0044-03-15 12:00:00+00 BC",
                r#""-0043-03-15T12:00:00.000000Z""#,
            ),
            (1184, -1, "infinity", r#""infinity""#),
            (
                1186,
                -1,
                "1 year 2 mons 3 days 04:05:06.7",
                r#""P1Y2M3DT4H5M6.7S""#,
            ),
            (1186, -1, "-1 days +02:00:00", r#""P0Y0M-1DT2H0M0S""#),
            (1186, -1, "00:00:00", r#""P0Y0M0DT0H0M0S""#),
            (17, -1, "\\x00ff10", r#""AP8Q""#),
            (17, -1, "\\x", r#""""#),
            (17, -1, "\\xffffffffff", r#""//////8=""#),
            (1560, 1, "1", "true"),
            (1560, 12, "101010101010", r#""qgo=""#),
            (1562, 12, "101", r#""BQ==""#),
            (1560, 12, "000000000001", r#""AQ==""#),
            (1560, 12, "000000000000", r#""""#),
            (1562, 1, "1", r#""AQ==""#),
            (1266, 3, "24:00:00+00", r#""24:00:00Z""#),
            (1007, -1, "{1,NULL,3}", "[1,null,3]"),
            (1007, -1, "{}", "[]"),
            (1007, -1, "{{1,2},{3,4}}", r#""{{1,2},{3,4}}""#),
            (1009, -1, "{a,\"b c\",NULL}", r#"["a","b c",null]"#),
            (
                1009,
                -1,
                "{\"NULL\",\"a\\\"b\\\\\",\"\"}",
                r#"["NULL","a\"b\\",""]"#,
            ),
            (1231, -1, "{1.50,2.00}", r#"["1.50","2.00"]"#),
            (
                1115,
                -1,
                "{\"2026-12-27 10:11:12.123456\"}",
                "[1798366272123456]",
            ),
            (
                600,
                -1,
                "(1,2.5)",
                r#"{"x":1.0,"y":2.5,"wkb":"AQEAAAAAAAAAAADwPwAAAAAAAARA","srid":null}"#,
            ),
            (2950, -1, "0b1c", r#""0b1c""#),
        ] {
            assert_eq!(of(oid, type_mod, text), expected, "{oid} {text}");
        }
    }

    #[test]
    fn a_text_no_rule_understands_is_written_as_it_is() {
        for (oid, text) in [
            (1082, "x"),
            (1083, "1"),
            (1114, "today"),
            (1184, "2026-12-27 01:11:12+09"),
            (1186, "3 fortnights"),
            (17, "abc"),
            (17, "\\xabc"),
            (1560, "2"),
            (600, "nowhere"),
            (1007, "1,2"),
            (1009, "{\"a"),
        ] {
            let expected = serde_json::Value::from(text).to_string();
            assert_eq!(of(oid, -1, text), expected, "{oid}");
        }
    }

    #[test]
    fn a_value_that_was_not_sent_has_the_type_of_its_column() {
        let of = |type_oid, type_name: &str| {
            let column = Column {
                name: "a".into(),
                type_oid,
                type_name: type_name.into(),
                type_mod: -1,
                is_key: false,
            };
            let mut out = String::new();
            value(&mut out, &column, &Value::Unchanged);
            out
        };
        let plain = r#""__debezium_unavailable_value""#;
        let bytes = r#""X19kZWJleml1bV91bmF2YWlsYWJsZV92YWx1ZQ==""#;
        assert_eq!(of(25, "text"), plain);
        assert_eq!(of(1700, "numeric"), plain);
        assert_eq!(of(17, "bytea"), bytes);
        assert_eq!(of(1009, "_text"), format!("[{plain}]"));
        assert_eq!(of(1001, "_bytea"), format!("[{bytes}]"));
        assert!(of(1007, "_int4").starts_with("[95,95,100,101,98,"));
        assert_eq!(of(16_500, "public._mood"), format!("[{plain}]"));
    }

    #[test]
    fn every_day_is_its_own_number() {
        for days in (-1_000_000..1_000_000).step_by(17) {
            let (year, month, day) = date_of(days);
            assert_eq!(days_of(year, month, day), days);
        }
        assert_eq!(date_of(0), (1970, 1, 1));
        assert_eq!(date_of(11_016), (2000, 2, 29));
    }
}
