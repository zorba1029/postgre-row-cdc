//! pgoutput protocol v1 decoder.
//!
//! Table-agnostic: it turns one pgoutput message into one typed [`Change`]. Deciding which
//! relations are supported, and how a row is stored, belongs to the caller (see `event.rs`).
use anyhow::{bail, ensure, Context, Result};
use std::{collections::HashMap, sync::Arc};

pub type Lsn = u64;

#[derive(Debug, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub type_oid: u32,
    pub type_mod: i32,
    /// Part of the replica identity key.
    pub is_key: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Relation {
    pub oid: u32,
    pub schema: String,
    pub name: String,
    /// Replica identity setting: b'd' default, b'n' nothing, b'f' full, b'i' index.
    pub identity: u8,
    pub columns: Vec<Column>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Cell {
    Null,
    Text(String),
    /// An unchanged TOAST value the server did not send.
    Unchanged,
}

pub type Tuple = Vec<Cell>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op {
    Insert,
    Update,
    Delete,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Change {
    Begin {
        xid: u32,
        /// LSN of the commit record; equals `commit_lsn` of the matching `Commit`.
        final_lsn: Lsn,
    },
    Row {
        relation: Arc<Relation>,
        op: Op,
        /// Old tuple ('O') or key tuple ('K'); `relation.identity` says which.
        before: Option<Tuple>,
        after: Option<Tuple>,
    },
    Commit {
        commit_lsn: Lsn,
        end_lsn: Lsn,
    },
    /// Not produced by the decoder: the streaming receiver emits it when the server reports
    /// its WAL position while no transaction is in flight.
    Idle {
        wal_end: Lsn,
    },
}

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

    fn tuple(&mut self, columns: usize) -> Result<Tuple> {
        ensure!(self.count()? == columns, "column count mismatch");
        (0..columns)
            .map(|_| {
                Ok(match self.byte()? {
                    b'n' => Cell::Null,
                    b'u' => Cell::Unchanged,
                    b't' => {
                        let len = self.u32()? as usize;
                        Cell::Text(std::str::from_utf8(self.take(len)?)?.to_owned())
                    }
                    tag => bail!("unsupported tuple tag {tag}"),
                })
            })
            .collect()
    }
}

#[derive(Default)]
pub struct Decoder {
    relations: HashMap<u32, Arc<Relation>>,
    in_txn: bool,
}

impl Decoder {
    /// Decodes one pgoutput message. Relation messages only update the cache and return `None`.
    pub fn decode(&mut self, data: &[u8]) -> Result<Option<Change>> {
        let mut r = Reader(data);
        let change = match r.byte()? {
            b'B' => {
                let final_lsn = r.u64()?;
                r.take(8)?; // commit timestamp
                Some(self.begin(r.u32()?, final_lsn)?)
            }
            b'R' => {
                let oid = r.u32()?;
                let schema = r.string()?;
                let name = r.string()?;
                let identity = r.byte()?;
                let columns = (0..r.count()?)
                    .map(|_| {
                        Ok(Column {
                            is_key: r.byte()? & 1 == 1,
                            name: r.string()?,
                            type_oid: r.u32()?,
                            type_mod: i32::from_be_bytes(r.int()?),
                        })
                    })
                    .collect::<Result<_>>()?;
                let relation = Relation {
                    oid,
                    schema,
                    name,
                    identity,
                    columns,
                };
                self.relations.insert(oid, Arc::new(relation));
                None
            }
            tag @ (b'I' | b'U' | b'D') => {
                ensure!(self.in_txn, "row outside transaction");
                let relation = self
                    .relations
                    .get(&r.u32()?)
                    .context("unknown relation")?
                    .clone();
                let n = relation.columns.len();
                let (op, before, after) = match tag {
                    b'I' => {
                        ensure!(r.byte()? == b'N', "expected new tuple");
                        (Op::Insert, None, Some(r.tuple(n)?))
                    }
                    b'U' => {
                        let mut kind = r.byte()?;
                        let before = if matches!(kind, b'K' | b'O') {
                            let old = r.tuple(n)?;
                            kind = r.byte()?;
                            Some(old)
                        } else {
                            None
                        };
                        ensure!(kind == b'N', "expected new tuple");
                        (Op::Update, before, Some(r.tuple(n)?))
                    }
                    _ => {
                        ensure!(matches!(r.byte()?, b'K' | b'O'), "expected old tuple");
                        (Op::Delete, Some(r.tuple(n)?), None)
                    }
                };
                Some(Change::Row {
                    relation,
                    op,
                    before,
                    after,
                })
            }
            b'C' => {
                ensure!(r.byte()? == 0, "unknown flags");
                let commit_lsn = r.u64()?;
                let end_lsn = r.u64()?;
                r.take(8)?; // commit timestamp
                Some(self.commit(commit_lsn, end_lsn)?)
            }
            tag => bail!("unsupported pgoutput tag {tag}"),
        };
        ensure!(r.0.is_empty(), "extra bytes");
        Ok(change)
    }

    /// Transaction start. Public because a replication client may hand over BEGIN and COMMIT
    /// already parsed, and the decoder still has to track the transaction boundary.
    pub fn begin(&mut self, xid: u32, final_lsn: Lsn) -> Result<Change> {
        ensure!(!self.in_txn, "nested BEGIN");
        self.in_txn = true;
        Ok(Change::Begin { xid, final_lsn })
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

/// Builders for pgoutput messages, shared by the unit tests of this crate.
#[cfg(test)]
pub mod testing {
    use super::Cell;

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

    pub fn tuple(kind: u8, cells: &[Cell]) -> Vec<u8> {
        let mut m = vec![kind];
        m.extend((cells.len() as u16).to_be_bytes());
        for cell in cells {
            match cell {
                Cell::Null => m.push(b'n'),
                Cell::Unchanged => m.push(b'u'),
                Cell::Text(s) => {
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

    pub fn text(s: &str) -> Cell {
        Cell::Text(s.to_owned())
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
        d.decode(&begin(751)).unwrap();
        assert_eq!(d.decode(&orders(identity)).unwrap(), None);
        d
    }

    #[test]
    fn malformed_input() {
        for input in [&b""[..], b"R", b"B", b"C", b"I", b"Z"] {
            assert!(Decoder::default().decode(input).is_err());
        }
    }

    #[test]
    fn transaction_happy_path() {
        let mut d = Decoder::default();
        assert_eq!(
            d.decode(&begin(751)).unwrap(),
            Some(Change::Begin {
                xid: 751,
                final_lsn: FINAL_LSN
            })
        );
        assert!(d.in_transaction());
        assert_eq!(d.decode(&orders(b'f')).unwrap(), None);

        let new = [text("5"), text("created")];
        let Some(Change::Row {
            relation,
            op,
            before,
            after,
        }) = d.decode(&row(b'I', ORDERS, &[tuple(b'N', &new)])).unwrap()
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
                type_mod: -1,
                is_key: true
            }
        );
        assert_eq!(relation.columns[1].type_oid, 25);
        assert_eq!((op, before, after), (Op::Insert, None, Some(new.to_vec())));

        let paid = [text("5"), text("paid")];
        let update = row(b'U', ORDERS, &[tuple(b'O', &new), tuple(b'N', &paid)]);
        let Some(Change::Row {
            op, before, after, ..
        }) = d.decode(&update).unwrap()
        else {
            panic!("expected a row")
        };
        assert_eq!(
            (op, before, after),
            (Op::Update, Some(new.to_vec()), Some(paid.to_vec()))
        );

        let delete = row(b'D', ORDERS, &[tuple(b'O', &paid)]);
        let Some(Change::Row {
            op, before, after, ..
        }) = d.decode(&delete).unwrap()
        else {
            panic!("expected a row")
        };
        assert_eq!((op, before, after), (Op::Delete, Some(paid.to_vec()), None));

        assert_eq!(
            d.decode(&commit(0x19D_46C8, 0x19D_46F8)).unwrap(),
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
        let new = [text("5"), text("paid")];
        let Some(Change::Row { before, .. }) =
            d.decode(&row(b'U', ORDERS, &[tuple(b'N', &new)])).unwrap()
        else {
            panic!("expected a row")
        };
        assert_eq!(before, None);

        let key = [text("5"), Cell::Null];
        let update = row(b'U', ORDERS, &[tuple(b'K', &key), tuple(b'N', &new)]);
        let Some(Change::Row { before, .. }) = d.decode(&update).unwrap() else {
            panic!("expected a row")
        };
        assert_eq!(before, Some(key.to_vec()));
    }

    #[test]
    fn null_and_unchanged_toast_cells() {
        let mut d = decoder_in_txn(b'f');
        let old = [text("값"), text("x")];
        let new = [Cell::Unchanged, Cell::Null];
        let update = row(b'U', ORDERS, &[tuple(b'O', &old), tuple(b'N', &new)]);
        let Some(Change::Row { after, .. }) = d.decode(&update).unwrap() else {
            panic!("expected a row")
        };
        assert_eq!(after, Some(new.to_vec()));
    }

    #[test]
    fn rejects_protocol_violations() {
        let new = tuple(b'N', &[text("5"), text("created")]);
        let insert = row(b'I', ORDERS, std::slice::from_ref(&new));

        // row before BEGIN, COMMIT before BEGIN, nested BEGIN
        assert!(Decoder::default().decode(&insert).is_err());
        assert!(Decoder::default().decode(&commit(1, 2)).is_err());
        assert!(decoder_in_txn(b'f').decode(&begin(752)).is_err());

        // unknown relation, column count mismatch, binary cell, trailing bytes
        let mut d = decoder_in_txn(b'f');
        assert!(d
            .decode(&row(b'I', ORDERS + 1, std::slice::from_ref(&new)))
            .is_err());
        assert!(d
            .decode(&row(b'I', ORDERS, &[tuple(b'N', &[text("5")])]))
            .is_err());
        let mut binary = row(b'I', ORDERS, &[]);
        binary.extend([b'N', 0, 2, b'b', 0, 0, 0, 1, 7, b'n']);
        assert!(d.decode(&binary).is_err());
        let mut trailing = insert.clone();
        trailing.push(0);
        assert!(d.decode(&trailing).is_err());

        // messages this version does not handle: truncate, type, origin, logical message
        for tag in *b"TYOM" {
            assert!(d.decode(&[tag, 0, 0, 0, 0]).is_err());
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
        d.decode(&wider).unwrap();
        let three = tuple(b'N', &[text("5"), text("created"), Cell::Null]);
        assert!(d.decode(&row(b'I', ORDERS, &[three])).is_ok());
        let two = tuple(b'N', &[text("5"), text("created")]);
        assert!(d.decode(&row(b'I', ORDERS, &[two])).is_err());
    }
}
