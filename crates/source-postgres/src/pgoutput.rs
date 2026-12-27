//! pgoutput protocol v1 decoder.
//!
//! Table-agnostic: it turns one pgoutput message into one typed [`Change`]. How a row is
//! stored belongs to the sink.
use crate::types::{self, Kind};
use anyhow::{bail, ensure, Context, Result};
use cdc_core::{Change, Column, Lsn, Old, Relation, RowOp, Tuple, Value};
use std::{collections::HashMap, sync::Arc};

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let (a, b) = self.0.split_at_checked(n).context("truncated pgoutput")?;
        self.0 = b;
        Ok(a)
    }

    fn byte(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn int<const N: usize>(&mut self) -> Result<[u8; N]> {
        Ok(self.take(N)?.try_into()?)
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(self.int()?))
    }

    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_be_bytes(self.int()?))
    }

    fn count(&mut self) -> Result<usize> {
        Ok(u16::from_be_bytes(self.int()?) as usize)
    }

    fn string(&mut self) -> Result<String> {
        let len = self
            .0
            .iter()
            .position(|&b| b == 0)
            .context("missing terminator")?;
        let s = std::str::from_utf8(self.take(len)?)?.to_owned();
        self.byte()?;
        Ok(s)
    }

    /// One value for each of `kinds`, the kinds of the relation's columns.
    fn tuple(&mut self, kinds: &[Kind]) -> Result<Tuple> {
        ensure!(self.count()? == kinds.len(), "column count mismatch");
        kinds
            .iter()
            .enumerate()
            .map(|(column, kind)| {
                Ok(match self.byte()? {
                    b'n' => Value::Null,
                    b'u' => Value::Unchanged,
                    b't' => {
                        let len = self.u32()? as usize;
                        let text = std::str::from_utf8(self.take(len)?)?.to_owned();
                        types::convert(*kind, text)
                            .with_context(|| format!("column {}", column + 1))?
                    }
                    tag => bail!("unsupported tuple tag {tag}"),
                })
            })
            .collect()
    }
}

/// A message that was read to its end and not applied yet.
enum Parsed {
    Begin {
        xid: u32,
        final_lsn: Lsn,
        commit_time: i64,
    },
    Commit {
        commit_lsn: Lsn,
        end_lsn: Lsn,
    },
    Relation(Relation),
    /// OID, schema (empty: `pg_catalog`), name.
    Type(u32, String, String),
    Row(Change),
    /// Read and dropped: the origin of a transaction that was replicated into the source,
    /// and a logical message (`pg_logical_emit_message`).
    Ignored,
}

#[derive(Debug, Default, Clone, PartialEq)]
pub struct Decoder {
    /// Each relation with the kinds of its columns' values.
    relations: HashMap<u32, (Arc<Relation>, Arc<[Kind]>)>,
    /// Names the server gave for types that are not built in, and how their values are
    /// carried.
    types: HashMap<u32, (String, Kind)>,
    in_txn: bool,
}

impl Decoder {
    /// Decodes one pgoutput message. Relation messages only update the cache and return `None`.
    /// A message that is refused leaves the decoder as it was: the whole message is read and
    /// checked before anything is changed.
    pub fn decode(&mut self, lsn: Lsn, data: &[u8]) -> Result<Option<Change>> {
        let mut r = Reader(data);
        let parsed = match r.byte()? {
            b'B' => {
                let final_lsn = r.u64()?;
                let commit_time = i64::from_be_bytes(r.int()?);
                Parsed::Begin {
                    xid: r.u32()?,
                    final_lsn,
                    commit_time: from_postgres_time(commit_time),
                }
            }
            b'R' => {
                let oid = r.u32()?;
                let schema = r.string()?;
                let name = r.string()?;
                let identity = r.byte()?;
                let columns = (0..r.count()?)
                    .map(|_| {
                        let is_key = r.byte()? & 1 == 1;
                        let name = r.string()?;
                        let type_oid = r.u32()?;
                        Ok(Column {
                            is_key,
                            name,
                            type_oid,
                            type_name: self.type_name(type_oid),
                            type_mod: i32::from_be_bytes(r.int()?),
                        })
                    })
                    .collect::<Result<_>>()?;
                Parsed::Relation(Relation {
                    oid,
                    schema,
                    name,
                    identity,
                    columns,
                })
            }
            tag @ (b'I' | b'U' | b'D') => {
                ensure!(self.in_txn, "row outside transaction");
                let (relation, kinds) = self
                    .relations
                    .get(&r.u32()?)
                    .context("unknown relation")?
                    .clone();
                let n = &kinds[..];
                let (op, old, new) = match tag {
                    b'I' => {
                        ensure!(r.byte()? == b'N', "expected new tuple");
                        (RowOp::Insert, Old::None, Some(r.tuple(n)?))
                    }
                    b'U' => {
                        let mut kind = r.byte()?;
                        let old = match kind {
                            b'K' | b'O' => {
                                let old = old_tuple(kind, r.tuple(n)?);
                                kind = r.byte()?;
                                old
                            }
                            _ => Old::None,
                        };
                        ensure!(kind == b'N', "expected new tuple");
                        (RowOp::Update, old, Some(r.tuple(n)?))
                    }
                    _ => {
                        let kind = r.byte()?;
                        ensure!(matches!(kind, b'K' | b'O'), "expected old tuple");
                        (RowOp::Delete, old_tuple(kind, r.tuple(n)?), None)
                    }
                };
                Parsed::Row(Change::Row {
                    lsn,
                    relation,
                    op,
                    old,
                    new,
                })
            }
            b'T' => {
                ensure!(self.in_txn, "truncate outside transaction");
                let count = r.u32()? as usize;
                let options = r.byte()?;
                ensure!(options & !3 == 0, "unknown truncate options {options}");
                let relations = (0..count)
                    .map(|_| {
                        let oid = r.u32()?;
                        let known = self.relations.get(&oid).context("unknown relation")?;
                        Ok(known.0.clone())
                    })
                    .collect::<Result<Vec<_>>>()?;
                ensure!(!relations.is_empty(), "truncate of no relation");
                Parsed::Row(Change::Truncate {
                    lsn,
                    relations,
                    cascade: options & 1 != 0,
                    restart_identity: options & 2 != 0,
                })
            }
            b'Y' => {
                let oid = r.u32()?;
                let schema = r.string()?;
                Parsed::Type(oid, schema, r.string()?)
            }
            // Neither is asked for by this pipeline, and both can come anyway: an origin
            // when the source is itself a subscriber, a message when the replication client
            // requests them. Their content is of no use here.
            b'O' => {
                r.u64()?; // commit position on the origin
                r.string()?;
                Parsed::Ignored
            }
            b'M' => {
                r.byte()?; // flags
                r.u64()?;
                r.string()?; // prefix
                let len = r.u32()? as usize;
                r.take(len)?;
                Parsed::Ignored
            }
            b'C' => {
                ensure!(r.byte()? == 0, "unknown flags");
                let commit_lsn = r.u64()?;
                let end_lsn = r.u64()?;
                r.take(8)?; // commit timestamp
                Parsed::Commit {
                    commit_lsn,
                    end_lsn,
                }
            }
            tag => bail!("unsupported pgoutput tag {tag}"),
        };
        ensure!(r.0.is_empty(), "extra bytes");
        Ok(match parsed {
            Parsed::Begin {
                xid,
                final_lsn,
                commit_time,
            } => Some(self.begin(xid, final_lsn, commit_time)?),
            Parsed::Commit {
                commit_lsn,
                end_lsn,
            } => Some(self.commit(commit_lsn, end_lsn)?),
            Parsed::Relation(relation) => {
                let kinds = relation
                    .columns
                    .iter()
                    .map(|c| self.kind(c.type_oid))
                    .collect();
                self.relations
                    .insert(relation.oid, (Arc::new(relation), kinds));
                None
            }
            Parsed::Type(oid, schema, name) => {
                // Only a name in `pg_catalog` (sent as an empty schema) says what the values
                // are: an enum of the user's called `bool` does not.
                let named = if schema.is_empty() {
                    (types::kind_by_name(&name), name)
                } else {
                    (Kind::Text, format!("{schema}.{name}"))
                };
                self.types.insert(oid, (named.1, named.0));
                None
            }
            Parsed::Row(change) => Some(change),
            Parsed::Ignored => None,
        })
    }

    /// Built-in types are named by the table; for any other the server sent a Type message
    /// before the Relation that uses it.
    fn type_name(&self, oid: u32) -> String {
        types::built_in(oid)
            .or_else(|| self.types.get(&oid).map(|named| named.0.clone()))
            .unwrap_or_else(|| types::unknown(oid))
    }

    fn kind(&self, oid: u32) -> Kind {
        if types::built_in(oid).is_some() {
            types::kind(oid)
        } else {
            self.types.get(&oid).map_or(Kind::Text, |named| named.1)
        }
    }

    /// `commit_time`: microseconds since 1970-01-01 UTC.
    pub fn begin(&mut self, xid: u32, final_lsn: Lsn, commit_time: i64) -> Result<Change> {
        ensure!(!self.in_txn, "nested BEGIN");
        self.in_txn = true;
        Ok(Change::Begin {
            xid,
            final_lsn,
            commit_time,
        })
    }

    pub fn commit(&mut self, commit_lsn: Lsn, end_lsn: Lsn) -> Result<Change> {
        ensure!(self.in_txn, "COMMIT without BEGIN");
        self.in_txn = false;
        Ok(Change::Commit {
            commit_lsn,
            end_lsn,
        })
    }

    pub fn in_transaction(&self) -> bool {
        self.in_txn
    }
}

fn old_tuple(kind: u8, tuple: Tuple) -> Old {
    if kind == b'K' {
        Old::Key(tuple)
    } else {
        Old::Full(tuple)
    }
}

/// The server counts microseconds from 2000-01-01.
pub fn from_postgres_time(micros: i64) -> i64 {
    micros.saturating_add(types::POSTGRES_EPOCH_MICROS)
}

/// Builders for pgoutput messages, shared by the unit tests of this crate.
#[cfg(test)]
pub mod testing {
    use super::Value;

    pub const FINAL_LSN: u64 = 0x19D_46C8;

    pub fn begin(xid: u32) -> Vec<u8> {
        let mut m = vec![b'B'];
        m.extend(FINAL_LSN.to_be_bytes());
        m.extend([0; 8]);
        m.extend(xid.to_be_bytes());
        m
    }

    pub fn commit(commit_lsn: u64, end_lsn: u64) -> Vec<u8> {
        let mut m = vec![b'C', 0];
        m.extend(commit_lsn.to_be_bytes());
        m.extend(end_lsn.to_be_bytes());
        m.extend([0; 8]);
        m
    }

    /// `columns`: (name, type oid, is key)
    pub fn relation(
        oid: u32,
        schema: &str,
        name: &str,
        identity: u8,
        columns: &[(&str, u32, bool)],
    ) -> Vec<u8> {
        let mut m = vec![b'R'];
        m.extend(oid.to_be_bytes());
        m.extend(schema.bytes().chain([0]));
        m.extend(name.bytes().chain([0]));
        m.push(identity);
        m.extend((columns.len() as u16).to_be_bytes());
        for (name, type_oid, key) in columns {
            m.push(*key as u8);
            m.extend(name.bytes().chain([0]));
            m.extend(type_oid.to_be_bytes());
            m.extend((-1i32).to_be_bytes());
        }
        m
    }

    pub fn tuple(kind: u8, cells: &[Value]) -> Vec<u8> {
        let mut m = vec![kind];
        m.extend((cells.len() as u16).to_be_bytes());
        for cell in cells {
            match cell {
                Value::Null => m.push(b'n'),
                Value::Unchanged => m.push(b'u'),
                // The text the server prints for the value.
                value => {
                    let s = match value {
                        Value::Text(s) => s.clone(),
                        Value::Bool(b) => if *b { "t" } else { "f" }.to_owned(),
                        Value::Int(n) => n.to_string(),
                        Value::Float(f) => f.to_string(),
                        Value::Null | Value::Unchanged => unreachable!(),
                    };
                    m.push(b't');
                    m.extend((s.len() as u32).to_be_bytes());
                    m.extend(s.bytes());
                }
            }
        }
        m
    }

    /// `tuples` are already-encoded tuples in wire order.
    pub fn row(tag: u8, oid: u32, tuples: &[Vec<u8>]) -> Vec<u8> {
        let mut m = vec![tag];
        m.extend(oid.to_be_bytes());
        m.extend(tuples.concat());
        m
    }

    pub fn text(s: &str) -> Value {
        Value::Text(s.to_owned())
    }

    pub fn int(n: i64) -> Value {
        Value::Int(n)
    }

    pub fn type_message(oid: u32, schema: &str, name: &str) -> Vec<u8> {
        let mut m = vec![b'Y'];
        m.extend(oid.to_be_bytes());
        m.extend(schema.bytes().chain([0]));
        m.extend(name.bytes().chain([0]));
        m
    }

    pub fn origin(lsn: u64, name: &str) -> Vec<u8> {
        let mut m = vec![b'O'];
        m.extend(lsn.to_be_bytes());
        m.extend(name.bytes().chain([0]));
        m
    }

    pub fn logical_message(prefix: &str, content: &[u8]) -> Vec<u8> {
        let mut m = vec![b'M', 1];
        m.extend(FINAL_LSN.to_be_bytes());
        m.extend(prefix.bytes().chain([0]));
        m.extend((content.len() as u32).to_be_bytes());
        m.extend(content);
        m
    }

    /// `options`: 1 CASCADE, 2 RESTART IDENTITY.
    pub fn truncate(options: u8, oids: &[u32]) -> Vec<u8> {
        let mut m = vec![b'T'];
        m.extend((oids.len() as u32).to_be_bytes());
        m.push(options);
        for oid in oids {
            m.extend(oid.to_be_bytes());
        }
        m
    }
}

#[cfg(test)]
mod tests {
    use super::{testing::*, *};

    const ORDERS: u32 = 16384;

    fn orders(identity: u8) -> Vec<u8> {
        relation(
            ORDERS,
            "public",
            "orders",
            identity,
            &[("id", 20, true), ("status", 25, false)],
        )
    }

    fn decoder_in_txn(identity: u8) -> Decoder {
        let mut d = Decoder::default();
        d.decode(7, &begin(751)).unwrap();
        assert_eq!(d.decode(7, &orders(identity)).unwrap(), None);
        d
    }

    #[test]
    fn malformed_input() {
        for input in [&b""[..], b"R", b"B", b"C", b"I", b"Z"] {
            assert!(Decoder::default().decode(7, input).is_err());
        }
    }

    #[test]
    fn transaction_happy_path() {
        let mut d = Decoder::default();
        assert_eq!(
            d.decode(7, &begin(751)).unwrap(),
            Some(Change::Begin {
                xid: 751,
                final_lsn: FINAL_LSN,
                commit_time: types::POSTGRES_EPOCH_MICROS,
            })
        );
        assert!(d.in_transaction());
        assert_eq!(d.decode(7, &orders(b'f')).unwrap(), None);

        let new = [int(5), text("created")];
        let Some(Change::Row {
            lsn: 7,
            relation,
            op,
            old,
            new: after,
        }) = d
            .decode(7, &row(b'I', ORDERS, &[tuple(b'N', &new)]))
            .unwrap()
        else {
            panic!("expected a row")
        };
        assert_eq!(
            (
                relation.schema.as_str(),
                relation.name.as_str(),
                relation.identity
            ),
            ("public", "orders", b'f')
        );
        assert_eq!(
            relation.columns[0],
            Column {
                name: "id".into(),
                type_oid: 20,
                type_name: "int8".into(),
                type_mod: -1,
                is_key: true
            }
        );
        assert_eq!(relation.columns[1].type_oid, 25);
        assert_eq!(relation.columns[1].type_name, "text");
        assert_eq!(
            (op, old, after),
            (RowOp::Insert, Old::None, Some(new.to_vec()))
        );

        let paid = [int(5), text("paid")];
        let update = row(b'U', ORDERS, &[tuple(b'O', &new), tuple(b'N', &paid)]);
        let Some(Change::Row {
            op,
            old,
            new: after,
            ..
        }) = d.decode(7, &update).unwrap()
        else {
            panic!("expected a row")
        };
        assert_eq!(
            (op, old, after),
            (RowOp::Update, Old::Full(new.to_vec()), Some(paid.to_vec()))
        );

        let delete = row(b'D', ORDERS, &[tuple(b'O', &paid)]);
        let Some(Change::Row {
            op,
            old,
            new: after,
            ..
        }) = d.decode(7, &delete).unwrap()
        else {
            panic!("expected a row")
        };
        assert_eq!(
            (op, old, after),
            (RowOp::Delete, Old::Full(paid.to_vec()), None)
        );

        assert_eq!(
            d.decode(7, &commit(0x19D_46C8, 0x19D_46F8)).unwrap(),
            Some(Change::Commit {
                commit_lsn: 0x19D_46C8,
                end_lsn: 0x19D_46F8
            })
        );
        assert!(!d.in_transaction());
    }

    #[test]
    fn update_without_old_tuple_and_with_key_tuple() {
        let mut d = decoder_in_txn(b'd');
        let new = [int(5), text("paid")];
        let Some(Change::Row { old, .. }) = d
            .decode(7, &row(b'U', ORDERS, &[tuple(b'N', &new)]))
            .unwrap()
        else {
            panic!("expected a row")
        };
        assert_eq!(old, Old::None);

        let key = [int(5), Value::Null];
        let update = row(b'U', ORDERS, &[tuple(b'K', &key), tuple(b'N', &new)]);
        let Some(Change::Row { old, .. }) = d.decode(7, &update).unwrap() else {
            panic!("expected a row")
        };
        assert_eq!(old, Old::Key(key.to_vec()));

        let delete = row(b'D', ORDERS, &[tuple(b'K', &key)]);
        let Some(Change::Row { op, old, new, .. }) = d.decode(7, &delete).unwrap() else {
            panic!("expected a row")
        };
        assert_eq!(
            (op, old, new),
            (RowOp::Delete, Old::Key(key.to_vec()), None)
        );
    }

    #[test]
    fn names_types_from_the_table_and_from_type_messages() {
        let mut d = Decoder::default();
        // An enum, a domain over bigint (the server names the base type, in pg_catalog),
        // and a type nobody named.
        assert_eq!(
            d.decode(7, &type_message(16500, "public", "mood")).unwrap(),
            None
        );
        assert_eq!(d.decode(7, &type_message(16501, "", "int8")).unwrap(), None);
        d.decode(7, &begin(1)).unwrap();
        let wide = relation(
            ORDERS,
            "public",
            "typed",
            b'd',
            &[
                ("id", 20, true),
                ("m", 16500, false),
                ("c", 16501, false),
                ("arr", 1007, false),
                ("x", 16502, false),
            ],
        );
        d.decode(7, &wide).unwrap();
        let cells = [int(1), text("ok"), int(5), text("{1,2}"), text("?")];
        let Some(Change::Row { relation, .. }) = d
            .decode(7, &row(b'I', ORDERS, &[tuple(b'N', &cells)]))
            .unwrap()
        else {
            panic!("expected a row")
        };
        let names: Vec<&str> = relation
            .columns
            .iter()
            .map(|c| c.type_name.as_str())
            .collect();
        assert_eq!(names, ["int8", "public.mood", "int8", "_int4", "oid:16502"]);
    }

    #[test]
    fn values_are_carried_by_the_type_of_their_column() {
        let mut d = Decoder::default();
        // A domain over boolean, and an enum of the user's that is called `bool`.
        d.decode(7, &type_message(16501, "", "bool")).unwrap();
        d.decode(7, &type_message(16502, "public", "bool")).unwrap();
        d.decode(7, &begin(1)).unwrap();
        let typed = relation(
            ORDERS,
            "public",
            "typed",
            b'd',
            &[
                ("id", 20, true),
                ("b", 16, false),
                ("f", 701, false),
                ("r", 700, false),
                ("n", 1700, false),
                ("j", 3802, false),
                ("flag", 16501, false),
                ("mood", 16502, false),
            ],
        );
        d.decode(7, &typed).unwrap();
        let wire = |texts: [&str; 8]| {
            let cells: Vec<Value> = texts.iter().map(|s| text(s)).collect();
            row(b'I', ORDERS, &[tuple(b'N', &cells)])
        };
        let Some(Change::Row { new, .. }) = d
            .decode(
                7,
                &wire([
                    "-9223372036854775808",
                    "t",
                    "5e-324",
                    "0.1",
                    "1.50",
                    "null",
                    "f",
                    "t",
                ]),
            )
            .unwrap()
        else {
            panic!("expected a row")
        };
        assert_eq!(
            new.unwrap(),
            vec![
                Value::Int(i64::MIN),
                Value::Bool(true),
                Value::Float(5e-324),
                Value::Float(0.1),
                text("1.50"),
                text("null"),
                Value::Bool(false),
                text("t"),
            ]
        );
        let Some(Change::Row { new, .. }) = d
            .decode(7, &wire(["1", "f", "NaN", "-0", "NaN", "{}", "t", "f"]))
            .unwrap()
        else {
            panic!("expected a row")
        };
        assert_eq!(
            new.unwrap()[2..4],
            [text("NaN"), text("-0")],
            "what a JSON number cannot say stays text"
        );

        // A text that does not fit its column: refused, and the decoder is as it was.
        let before = d.clone();
        for bad in [
            ["x", "t", "1", "1", "1", "1", "t", "t"],
            ["1", "true", "1", "1", "1", "1", "t", "t"],
            ["1", "t", "one", "1", "1", "1", "t", "t"],
            ["1", "t", "1", "1", "1", "1", "yes", "t"],
        ] {
            assert!(d.decode(7, &wire(bad)).is_err());
            assert_eq!(d, before);
        }
    }

    #[test]
    fn truncate_names_its_relations_and_options() {
        let mut d = decoder_in_txn(b'd');
        let other = relation(ORDERS + 1, "public", "items", b'd', &[("id", 20, true)]);
        d.decode(7, &other).unwrap();
        let Some(Change::Truncate {
            lsn: 7,
            relations,
            cascade,
            restart_identity,
        }) = d.decode(7, &truncate(3, &[ORDERS, ORDERS + 1])).unwrap()
        else {
            panic!("expected a truncate")
        };
        let names: Vec<&str> = relations.iter().map(|r| r.name.as_str()).collect();
        assert_eq!(names, ["orders", "items"]);
        assert!(cascade && restart_identity);
        assert!(matches!(
            d.decode(7, &truncate(0, &[ORDERS])).unwrap(),
            Some(Change::Truncate {
                cascade: false,
                restart_identity: false,
                ..
            })
        ));
        // an unknown relation, an unknown option, no relation, outside a transaction
        assert!(d.decode(7, &truncate(0, &[ORDERS + 9])).is_err());
        assert!(d.decode(7, &truncate(4, &[ORDERS])).is_err());
        assert!(d.decode(7, &truncate(0, &[])).is_err());
        assert!(Decoder::default()
            .decode(7, &truncate(0, &[ORDERS]))
            .is_err());
    }

    #[test]
    fn origin_and_logical_messages_are_dropped() {
        let mut d = decoder_in_txn(b'f');
        let before = d.clone();
        assert_eq!(d.decode(7, &origin(7, "other-server")).unwrap(), None);
        assert_eq!(
            d.decode(7, &logical_message("audit", b"anything")).unwrap(),
            None
        );
        assert_eq!(d, before);
    }

    #[test]
    fn commit_time_counts_from_1970() {
        let mut message = vec![b'B'];
        message.extend(FINAL_LSN.to_be_bytes());
        message.extend(1_000_000i64.to_be_bytes());
        message.extend(9u32.to_be_bytes());
        assert_eq!(
            Decoder::default().decode(7, &message).unwrap(),
            Some(Change::Begin {
                xid: 9,
                final_lsn: FINAL_LSN,
                commit_time: 946_684_801_000_000,
            })
        );
    }

    #[test]
    fn null_and_unchanged_toast_cells() {
        let mut d = decoder_in_txn(b'f');
        let old = [int(7), text("값")];
        let new = [Value::Null, Value::Unchanged];
        let update = row(b'U', ORDERS, &[tuple(b'O', &old), tuple(b'N', &new)]);
        let Some(Change::Row { new: after, .. }) = d.decode(7, &update).unwrap() else {
            panic!("expected a row")
        };
        assert_eq!(after, Some(new.to_vec()));
    }

    #[test]
    fn rejects_protocol_violations() {
        let new = tuple(b'N', &[int(5), text("created")]);
        let insert = row(b'I', ORDERS, std::slice::from_ref(&new));

        // row before BEGIN, COMMIT before BEGIN, nested BEGIN
        assert!(Decoder::default().decode(7, &insert).is_err());
        assert!(Decoder::default().decode(7, &commit(1, 2)).is_err());
        assert!(decoder_in_txn(b'f').decode(7, &begin(752)).is_err());

        // unknown relation, column count mismatch, binary cell, trailing bytes
        let mut d = decoder_in_txn(b'f');
        assert!(d
            .decode(7, &row(b'I', ORDERS + 1, std::slice::from_ref(&new)))
            .is_err());
        assert!(d
            .decode(7, &row(b'I', ORDERS, &[tuple(b'N', &[int(5)])]))
            .is_err());
        let mut binary = row(b'I', ORDERS, &[]);
        binary.extend([b'N', 0, 2, b'b', 0, 0, 0, 1, 7, b'n']);
        assert!(d.decode(7, &binary).is_err());
        let mut trailing = insert.clone();
        trailing.push(0);
        assert!(d.decode(7, &trailing).is_err());

        // messages of a transaction streamed while in progress are not asked for
        for tag in *b"SEcA" {
            assert!(d.decode(7, &[tag, 0, 0, 0, 0]).is_err());
        }
    }

    #[test]
    fn relation_message_replaces_cached_schema() {
        let mut d = decoder_in_txn(b'f');
        let wider = relation(
            ORDERS,
            "public",
            "orders",
            b'f',
            &[("id", 20, true), ("status", 25, false), ("note", 25, false)],
        );
        d.decode(7, &wider).unwrap();
        let three = tuple(b'N', &[int(5), text("created"), Value::Null]);
        assert!(d.decode(7, &row(b'I', ORDERS, &[three])).is_ok());
        let two = tuple(b'N', &[int(5), text("created")]);
        assert!(d.decode(7, &row(b'I', ORDERS, &[two])).is_err());
    }
}
