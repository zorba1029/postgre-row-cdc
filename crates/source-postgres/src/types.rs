//! Names of PostgreSQL's built-in types by OID. The server sends a Type message only for
//! types that are not built in, so the names of these come from here.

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

    #[test]
    fn no_oid_is_listed_twice() {
        let mut seen = std::collections::HashSet::new();
        for &(element, _, array) in BUILT_IN {
            assert!(seen.insert(element), "{element}");
            assert!(array == 0 || seen.insert(array), "{array}");
        }
    }
}
