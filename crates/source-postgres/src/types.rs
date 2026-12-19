//! Names of PostgreSQL's built-in types by OID. The server sends a Type message only for
//! types that are not built in, so the names of these come from here.

use anyhow::{bail, ensure, Context, Result};
use cdc_core::Value;

/// Microseconds from 1970-01-01 to 2000-01-01, the epoch of the server's timestamps.
pub const POSTGRES_EPOCH_MICROS: i64 = 946_684_800_000_000;

/// (OID, name, OID of its array type). 0: no array type listed.
const BUILT_IN: &[(u32, &str, u32)] = &[
    (16, "bool", 1000),
    (17, "bytea", 1001),
    (18, "char", 1002),
    (19, "name", 1003),
    (20, "int8", 1016),
    (21, "int2", 1005),
    (23, "int4", 1007),
    (24, "regproc", 1008),
    (25, "text", 1009),
    (26, "oid", 1028),
    (28, "xid", 1011),
    (114, "json", 199),
    (142, "xml", 143),
    (600, "point", 1017),
    (650, "cidr", 651),
    (700, "float4", 1021),
    (701, "float8", 1022),
    (774, "macaddr8", 775),
    (790, "money", 791),
    (829, "macaddr", 1040),
    (869, "inet", 1041),
    (1042, "bpchar", 1014),
    (1043, "varchar", 1015),
    (1082, "date", 1182),
    (1083, "time", 1183),
    (1114, "timestamp", 1115),
    (1184, "timestamptz", 1185),
    (1186, "interval", 1187),
    (1266, "timetz", 1270),
    (1560, "bit", 1561),
    (1562, "varbit", 1563),
    (1700, "numeric", 1231),
    (2950, "uuid", 2951),
    (3220, "pg_lsn", 3221),
    (3614, "tsvector", 3643),
    (3615, "tsquery", 3645),
    (3802, "jsonb", 3807),
    (3904, "int4range", 3905),
    (3906, "numrange", 3907),
    (3908, "tsrange", 3909),
    (3910, "tstzrange", 3911),
    (3912, "daterange", 3913),
    (3926, "int8range", 3927),
];

/// The name of a built-in type, `_name` for its array type as the server calls it.
pub fn built_in(oid: u32) -> Option<String> {
    BUILT_IN.iter().find_map(|&(element, name, array)| {
        if oid == element {
            Some(name.to_owned())
        } else if oid == array && array != 0 {
            Some(format!("_{name}"))
        } else {
            None
        }
    })
}

/// How the text of a value is carried. The rule is that the value comes back the same when
/// it is put into a column of its type again, also after it was stored as JSON.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Bool,
    Int,
    Float,
    /// Everything else, `numeric`, `json` and `jsonb` included: the server's text.
    Text,
}

/// The kind of a built-in type.
pub fn kind(oid: u32) -> Kind {
    match oid {
        16 => Kind::Bool,
        20 | 21 | 23 | 26 => Kind::Int,
        700 | 701 => Kind::Float,
        _ => Kind::Text,
    }
}

/// The kind of a type the server named in `pg_catalog`: what it sends for a domain is the
/// name of the domain's base type.
pub fn kind_by_name(name: &str) -> Kind {
    match name {
        "bool" => Kind::Bool,
        "int2" | "int4" | "int8" | "oid" => Kind::Int,
        "float4" | "float8" => Kind::Float,
        _ => Kind::Text,
    }
}

/// Text of the server into a value. A text that does not fit its type is an error: it means
/// the stream is not what this program takes it for.
pub fn convert(kind: Kind, text: String) -> Result<Value> {
    Ok(match kind {
        Kind::Text => Value::Text(text),
        Kind::Bool => match text.as_str() {
            "t" => Value::Bool(true),
            "f" => Value::Bool(false),
            _ => bail!("not a boolean: {text:?}"),
        },
        Kind::Int => Value::Int(
            text.parse()
                .with_context(|| format!("not an integer: {text:?}"))?,
        ),
        // Read as double precision also for `float4`: through single precision `0.1`
        // would become 0.10000000149011612.
        Kind::Float => match text.as_str() {
            // No JSON number says these.
            "NaN" | "Infinity" | "-Infinity" => Value::Text(text),
            _ => {
                let number: f64 = text
                    .parse()
                    .with_context(|| format!("not a number: {text:?}"))?;
                ensure!(number.is_finite(), "not a finite number: {text:?}");
                if number == 0.0 && number.is_sign_negative() {
                    // `jsonb` keeps numbers as `numeric`, which has no negative zero.
                    Value::Text(text)
                } else {
                    Value::Float(number)
                }
            }
        },
    })
}

/// The name recorded for a type the table above does not know and the server did not name.
pub fn unknown(oid: u32) -> String {
    format!("oid:{oid}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_elements_and_arrays() {
        assert_eq!(built_in(20).as_deref(), Some("int8"));
        assert_eq!(built_in(1007).as_deref(), Some("_int4"));
        assert_eq!(built_in(3807).as_deref(), Some("_jsonb"));
        assert_eq!(built_in(16384), None);
        assert_eq!(unknown(16384), "oid:16384");
    }

    fn value(kind: Kind, text: &str) -> Value {
        convert(kind, text.to_owned()).unwrap()
    }

    #[test]
    fn kinds_of_built_in_types_and_of_names() {
        for (oid, name, expected) in [
            (16, "bool", Kind::Bool),
            (21, "int2", Kind::Int),
            (23, "int4", Kind::Int),
            (20, "int8", Kind::Int),
            (26, "oid", Kind::Int),
            (700, "float4", Kind::Float),
            (701, "float8", Kind::Float),
            (1700, "numeric", Kind::Text),
            (114, "json", Kind::Text),
            (3802, "jsonb", Kind::Text),
            (25, "text", Kind::Text),
            (1016, "_int8", Kind::Text),
            (1184, "timestamptz", Kind::Text),
        ] {
            assert_eq!(kind(oid), expected, "{name}");
            assert_eq!(kind_by_name(name), expected, "{name}");
            // The table of names and the table of kinds speak of the same types.
            assert_eq!(built_in(oid).as_deref(), Some(name));
        }
        assert_eq!(kind(16384), Kind::Text);
    }

    #[test]
    fn booleans_and_integers() {
        assert_eq!(value(Kind::Bool, "t"), Value::Bool(true));
        assert_eq!(value(Kind::Bool, "f"), Value::Bool(false));
        assert_eq!(
            value(Kind::Int, "9223372036854775807"),
            Value::Int(i64::MAX)
        );
        assert_eq!(
            value(Kind::Int, "-9223372036854775808"),
            Value::Int(i64::MIN)
        );
        assert_eq!(value(Kind::Int, "0"), Value::Int(0));
        // The largest oid.
        assert_eq!(value(Kind::Int, "4294967295"), Value::Int(4_294_967_295));
        for (kind, text) in [
            (Kind::Bool, "true"),
            (Kind::Bool, ""),
            (Kind::Int, ""),
            (Kind::Int, "1.0"),
            (Kind::Int, " 1"),
            (Kind::Int, "9223372036854775808"),
            (Kind::Float, ""),
            (Kind::Float, "one"),
            (Kind::Float, "1e999"),
            (Kind::Float, "inf"),
        ] {
            assert!(convert(kind, text.to_owned()).is_err(), "{kind:?} {text:?}");
        }
    }

    #[test]
    fn floats_keep_their_value() {
        assert_eq!(value(Kind::Float, "1.5"), Value::Float(1.5));
        assert_eq!(value(Kind::Float, "1e+308"), Value::Float(1e308));
        assert_eq!(
            value(Kind::Float, "1.7976931348623157e+308"),
            Value::Float(f64::MAX)
        );
        assert_eq!(value(Kind::Float, "5e-324"), Value::Float(5e-324));
        assert_eq!(value(Kind::Float, "0"), Value::Float(0.0));
        // A float4: the text, not the single-precision value widened.
        assert_eq!(value(Kind::Float, "0.1"), Value::Float(0.1));
        assert_ne!(value(Kind::Float, "0.1"), Value::Float(f64::from(0.1f32)));
        // What a JSON number, or a number in `jsonb`, cannot say stays text.
        for text in ["NaN", "Infinity", "-Infinity", "-0"] {
            assert_eq!(value(Kind::Float, text), Value::Text(text.into()));
        }
    }

    #[test]
    fn everything_else_is_the_text() {
        for text in ["", "null", "NaN", "1.50", "{\"a\": null}", "\\x00"] {
            assert_eq!(value(Kind::Text, text), Value::Text(text.into()));
        }
    }

    #[test]
    fn no_oid_is_listed_twice() {
        let mut seen = std::collections::HashSet::new();
        for &(element, _, array) in BUILT_IN {
            assert!(seen.insert(element), "{element}");
            assert!(array == 0 || seen.insert(array), "{array}");
        }
    }
}
