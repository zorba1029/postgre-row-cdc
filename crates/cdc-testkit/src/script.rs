//! What the fake server holds: committed transactions in commit order, with WAL in between
//! that is not published.
use crate::Rng;
use cdc_core::{Change, Column, Lsn, Old, Relation, RowEvent, RowOp, Tuple, TxInfo, Value};
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Transaction {
    pub xid: u32,
    /// Position of the commit record.
    pub commit_lsn: Lsn,
    /// Position after the commit record.
    pub end_lsn: Lsn,
    pub rows: Vec<Row>,
}

impl Transaction {
    /// The commit time is made up from the position, so that it is the same in every run.
    pub fn tx(&self) -> TxInfo {
        TxInfo {
            xid: self.xid,
            commit_time: self.commit_lsn as i64,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Row {
    pub relation: Arc<Relation>,
    pub op: RowOp,
    pub old: Old,
    pub new: Option<Tuple>,
}

/// How large a generated script is.
#[derive(Debug, Clone, Copy)]
pub struct Shape {
    pub transactions: usize,
    /// Most transactions have up to this many rows,
    pub rows: u64,
    /// and one in `big_one_in` has up to `big_rows` (0: none).
    pub big_one_in: u32,
    pub big_rows: u64,
}

impl Default for Shape {
    fn default() -> Self {
        Self {
            transactions: 40,
            rows: 6,
            big_one_in: 12,
            big_rows: 2500,
        }
    }
}

#[derive(Debug, Clone)]
pub struct Script {
    /// Several tables with different replica identities: the pipeline must not care.
    pub relations: Vec<Arc<Relation>>,
    /// Where the slot was created: before the first transaction.
    pub origin: Lsn,
    pub transactions: Vec<Transaction>,
    /// End of the server's WAL, at or after the last transaction.
    pub wal_end: Lsn,
}

impl Script {
    pub fn generate(seed: u64, shape: Shape) -> Self {
        let mut rng = Rng::new(seed ^ 0x5C81_97A1);
        let column = |name: &str, is_key| Column {
            name: name.into(),
            type_oid: 25,
            type_name: "text".into(),
            type_mod: -1,
            is_key,
        };
        let relation = |oid, schema: &str, name: &str, identity, extra: &[&str]| {
            let mut columns = vec![column("id", true)];
            columns.extend(extra.iter().map(|name| column(name, false)));
            Arc::new(Relation {
                oid,
                schema: schema.into(),
                name: name.into(),
                identity,
                columns,
            })
        };
        let relations = vec![
            relation(16384, "public", "orders", b'f', &["status"]),
            relation(16390, "public", "customers", b'd', &["name", "tier"]),
            relation(16402, "audit", "log", b'd', &[]),
        ];
        let origin = 0x0100_0000;
        let mut at = origin;
        let mut transactions = Vec::with_capacity(shape.transactions);
        for n in 0..shape.transactions {
            // Unpublished WAL before the transaction, sometimes a lot of it.
            at += if rng.one_in(5) {
                rng.between(10_000, 500_000)
            } else {
                rng.between(8, 400)
            };
            let rows = if rng.one_in(shape.big_one_in) {
                rng.between(shape.rows, shape.big_rows)
            } else {
                rng.below(shape.rows + 1)
            };
            let rows = (0..rows)
                .map(|row| {
                    let relation = relations[rng.below(relations.len() as u64) as usize].clone();
                    let tuple = |what: &str| {
                        let cell =
                            |name: &str| Value::Text(format!("{seed}-{n}-{row}-{name}-{what}"));
                        relation
                            .columns
                            .iter()
                            .map(|c| cell(&c.name))
                            .collect::<Vec<_>>()
                    };
                    let (op, old, new) = match rng.below(3) {
                        0 => (RowOp::Insert, Old::None, Some(tuple("new"))),
                        1 => (RowOp::Update, Old::Full(tuple("old")), Some(tuple("new"))),
                        _ => (RowOp::Delete, Old::Full(tuple("old")), None),
                    };
                    Row {
                        relation,
                        op,
                        old,
                        new,
                    }
                })
                .collect::<Vec<_>>();
            let commit_lsn = at + 64 * rows.len() as u64 + 8;
            let end_lsn = commit_lsn + 48;
            at = end_lsn;
            transactions.push(Transaction {
                xid: 700 + n as u32,
                commit_lsn,
                end_lsn,
                rows,
            });
        }
        Self {
            relations,
            origin,
            transactions,
            wal_end: at + rng.between(0, 5000),
        }
    }

    /// End of the last transaction, or the origin if there is none.
    pub fn last_end(&self) -> Lsn {
        self.transactions.last().map_or(self.origin, |t| t.end_lsn)
    }

    /// The change that carries row `index` of `transaction`.
    pub fn change(transaction: &Transaction, index: usize) -> Change {
        let row = transaction.rows[index].clone();
        Change::Row {
            relation: row.relation,
            op: row.op,
            old: row.old,
            new: row.new,
        }
    }

    /// Every row event a correct pipeline stores, in order.
    pub fn events(&self) -> Vec<RowEvent> {
        let mut events = vec![];
        for t in &self.transactions {
            for (index, row) in t.rows.iter().enumerate() {
                events.push(RowEvent {
                    position: t.commit_lsn,
                    index: index as u32,
                    tx: Some(t.tx()),
                    relation: row.relation.clone(),
                    op: row.op.into(),
                    old: row.old.clone(),
                    new: row.new.clone(),
                });
            }
        }
        events
    }

    pub fn rows(&self) -> usize {
        self.transactions.iter().map(|t| t.rows.len()).sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_seed_gives_one_script() {
        let a = Script::generate(11, Shape::default());
        let b = Script::generate(11, Shape::default());
        assert_eq!(a.transactions, b.transactions);
        assert_ne!(
            a.transactions,
            Script::generate(12, Shape::default()).transactions
        );
    }

    #[test]
    fn positions_only_grow() {
        let script = Script::generate(3, Shape::default());
        let mut at = script.origin;
        for t in &script.transactions {
            assert!(at < t.commit_lsn && t.commit_lsn < t.end_lsn);
            at = t.end_lsn;
        }
        assert!(script.wal_end >= at);
        assert_eq!(script.transactions.len(), 40);
        assert!(script.transactions.iter().any(|t| t.rows.is_empty()));
        assert!(script.transactions.iter().any(|t| t.rows.len() > 6));
        // Every table of the script is used.
        for relation in &script.relations {
            assert!(script.events().iter().any(|e| e.relation == *relation));
        }
    }
}
