//! What the fake server holds: committed transactions in commit order, with WAL in between
//! that is not published.
use crate::Rng;
use cdc_core::{Change, Column, Lsn, Old, Op, Relation, RowEvent, RowOp, Tuple, TxInfo, Value};
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Transaction {
    pub xid: u32,
    /// Position of the commit record.
    pub commit_lsn: Lsn,
    /// Position after the commit record.
    pub end_lsn: Lsn,
    /// What the server sends between BEGIN and COMMIT.
    pub steps: Vec<Step>,
}

impl Transaction {
    /// The commit time is made up from the position, so that it is the same in every run.
    pub fn tx(&self) -> TxInfo {
        TxInfo {
            xid: self.xid,
            commit_time: self.commit_lsn as i64,
        }
    }

    /// Where step `index` is in the WAL: before the commit record, in the order of the steps.
    pub fn step_lsn(&self, index: usize) -> Lsn {
        self.commit_lsn
            .saturating_sub((self.steps.len() - index) as Lsn)
    }

    /// The events a correct pipeline stores of this transaction.
    pub fn events(&self) -> usize {
        self.steps.iter().map(Step::events).sum()
    }
}

/// One message of the server inside a transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Step {
    Row(Row),
    /// One statement emptied these tables: one event for each.
    Truncate {
        relations: Vec<Arc<Relation>>,
        cascade: bool,
        restart_identity: bool,
    },
}

impl Step {
    pub fn events(&self) -> usize {
        match self {
            Self::Row(_) => 1,
            Self::Truncate { relations, .. } => relations.len(),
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
    /// Most transactions have up to this many steps,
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
    /// The tables as they are defined at the start: every kind of replica identity. Their
    /// definitions are replaced while the script goes on.
    pub relations: Vec<Arc<Relation>>,
    /// Where the slot was created: before the first transaction.
    pub origin: Lsn,
    pub transactions: Vec<Transaction>,
    /// End of the server's WAL, at or after the last transaction.
    pub wal_end: Lsn,
}

fn column(name: &str, is_key: bool) -> Column {
    Column {
        name: name.into(),
        type_oid: 25,
        type_name: "text".into(),
        type_mod: -1,
        is_key,
    }
}

/// A definition that takes the place of `now`: the server sends one when the table was
/// changed, and also when nothing of it changed (after it lost what it had sent).
fn replaced(rng: &mut Rng, now: &Relation, n: usize) -> Arc<Relation> {
    let mut next = Relation {
        oid: now.oid,
        schema: now.schema.clone(),
        name: now.name.clone(),
        identity: now.identity,
        columns: now
            .columns
            .iter()
            .map(|c| column(&c.name, c.is_key))
            .collect(),
    };
    match rng.below(4) {
        // The same content again.
        0 => {}
        1 => next.columns.push(column(&format!("added{n}"), false)),
        // The last column that is not part of the key goes; without one, one is added.
        2 => match next.columns.iter().rposition(|c| !c.is_key) {
            Some(at) if next.columns.len() > 1 => drop(next.columns.remove(at)),
            _ => next.columns.push(column(&format!("added{n}"), false)),
        },
        // The identity changes between the key and the whole row.
        _ => match next.identity {
            b'd' => next.identity = b'f',
            b'f' if next.columns.iter().any(|c| c.is_key) => next.identity = b'd',
            _ => next.columns.push(column(&format!("added{n}"), false)),
        },
    }
    Arc::new(next)
}

/// A value of any kind the decoder makes. Key columns always get a text.
fn value(rng: &mut Rng, tag: &str, column: &Column) -> Value {
    let kind = if column.is_key { 9 } else { rng.below(10) };
    match kind {
        0 => Value::Null,
        1 => Value::Bool(rng.one_in(2)),
        2 => Value::Int(rng.next_u64() as i64),
        3 => Value::Float(f64::from(rng.below(2_000_001) as i32 - 1_000_000) / 8.0),
        _ => Value::Text(format!("{tag}-{}", column.name)),
    }
}

/// A row change of the kind the table's replica identity allows.
fn row(rng: &mut Rng, relation: &Arc<Relation>, tag: &str) -> Row {
    let tuple = |rng: &mut Rng, what: &str| -> Tuple {
        let tag = format!("{tag}-{what}");
        let columns = relation.columns.iter();
        columns.map(|c| value(rng, &tag, c)).collect()
    };
    // The replica identity alone: every other column is NULL.
    let key = |rng: &mut Rng| -> Tuple {
        let tag = format!("{tag}-old");
        let columns = relation.columns.iter();
        columns
            .map(|c| match c.is_key {
                true => value(rng, &tag, c),
                false => Value::Null,
            })
            .collect()
    };
    let op = match relation.identity {
        // Without an identity the server refuses UPDATE and DELETE.
        b'n' => RowOp::Insert,
        _ => [RowOp::Insert, RowOp::Update, RowOp::Delete][rng.below(3) as usize],
    };
    let full = relation.identity == b'f';
    let (old, new) = match op {
        RowOp::Insert => (Old::None, Some(tuple(rng, "new"))),
        RowOp::Update if full => (Old::Full(tuple(rng, "old")), Some(tuple(rng, "new"))),
        RowOp::Update => {
            // The key is sent only when the UPDATE changed it; a long value that was not
            // changed is not sent at all.
            let old = match rng.one_in(3) {
                true => Old::Key(key(rng)),
                false => Old::None,
            };
            let mut new = tuple(rng, "new");
            for (value, column) in new.iter_mut().zip(&relation.columns) {
                if !column.is_key && rng.one_in(4) {
                    *value = Value::Unchanged;
                }
            }
            (old, Some(new))
        }
        RowOp::Delete if full => (Old::Full(tuple(rng, "old")), None),
        RowOp::Delete => (Old::Key(key(rng)), None),
    };
    Row {
        relation: relation.clone(),
        op,
        old,
        new,
    }
}

impl Script {
    pub fn generate(seed: u64, shape: Shape) -> Self {
        let mut rng = Rng::new(seed ^ 0x5C81_97A1);
        let relation = |oid, schema: &str, name: &str, identity, key: bool, extra: &[&str]| {
            let mut columns = vec![column("id", key)];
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
            relation(16384, "public", "orders", b'f', true, &["status"]),
            relation(16390, "public", "customers", b'd', true, &["name", "tier"]),
            relation(16402, "audit", "log", b'd', true, &[]),
            relation(
                16410,
                "public",
                "accounts",
                b'i',
                true,
                &["balance", "memo"],
            ),
            relation(16420, "public", "notes", b'n', false, &["text"]),
        ];
        // The definition of each table as the server has it now.
        let mut tables = relations.clone();
        let origin = 0x0100_0000;
        let mut at = origin;
        let mut transactions = Vec::with_capacity(shape.transactions);
        let mut replacements = 0;
        for n in 0..shape.transactions {
            // Unpublished WAL before the transaction, sometimes a lot of it.
            at += if rng.one_in(5) {
                rng.between(10_000, 500_000)
            } else {
                rng.between(8, 400)
            };
            let steps = if rng.one_in(shape.big_one_in) {
                rng.between(shape.rows, shape.big_rows)
            } else {
                rng.below(shape.rows + 1)
            };
            let steps = (0..steps)
                .map(|step| {
                    // DDL between transactions, and now and then inside one.
                    if rng.one_in(if step == 0 { 6 } else { 60 }) {
                        let table = rng.below(tables.len() as u64) as usize;
                        replacements += 1;
                        tables[table] = replaced(&mut rng, &tables[table], replacements);
                    }
                    if rng.one_in(15) {
                        let first = rng.below(tables.len() as u64) as usize;
                        let count = rng.between(1, 3) as usize;
                        return Step::Truncate {
                            relations: (0..count)
                                .map(|k| tables[(first + k) % tables.len()].clone())
                                .collect(),
                            cascade: rng.one_in(2),
                            restart_identity: rng.one_in(2),
                        };
                    }
                    let relation = &tables[rng.below(tables.len() as u64) as usize];
                    Step::Row(row(&mut rng, relation, &format!("{seed}-{n}-{step}")))
                })
                .collect::<Vec<_>>();
            let events: usize = steps.iter().map(Step::events).sum();
            let commit_lsn = at + 64 * events as u64 + 8;
            let end_lsn = commit_lsn + 48;
            at = end_lsn;
            transactions.push(Transaction {
                xid: 700 + n as u32,
                commit_lsn,
                end_lsn,
                steps,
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

    /// The change that carries step `index` of `transaction`.
    pub fn change(transaction: &Transaction, index: usize) -> Change {
        let lsn = transaction.step_lsn(index);
        match transaction.steps[index].clone() {
            Step::Row(row) => Change::Row {
                lsn,
                relation: row.relation,
                op: row.op,
                old: row.old,
                new: row.new,
            },
            Step::Truncate {
                relations,
                cascade,
                restart_identity,
            } => Change::Truncate {
                lsn,
                relations,
                cascade,
                restart_identity,
            },
        }
    }

    /// Every event a correct pipeline stores, in order.
    pub fn events(&self) -> Vec<RowEvent> {
        let mut events = vec![];
        for t in &self.transactions {
            let mut index = 0;
            let mut event = |lsn, relation: &Arc<Relation>, op, old: &Old, new: &Option<Tuple>| {
                events.push(RowEvent {
                    position: t.commit_lsn,
                    index,
                    lsn,
                    tx: Some(t.tx()),
                    relation: relation.clone(),
                    op,
                    old: old.clone(),
                    new: new.clone(),
                });
                index += 1;
            };
            for (n, step) in t.steps.iter().enumerate() {
                let lsn = t.step_lsn(n);
                match step {
                    Step::Row(row) => event(lsn, &row.relation, row.op.into(), &row.old, &row.new),
                    Step::Truncate {
                        relations,
                        cascade,
                        restart_identity,
                    } => {
                        let op = Op::Truncate {
                            cascade: *cascade,
                            restart_identity: *restart_identity,
                        };
                        for relation in relations {
                            event(lsn, relation, op, &Old::None, &None);
                        }
                    }
                }
            }
        }
        events
    }

    /// What a snapshot made at `at` shows of a table: its definition, and rows that are
    /// made up from what the script did to the table before `at`, so that a snapshot at
    /// another position shows other rows.
    pub fn table_at(&self, oid: u32, at: Lsn) -> (Arc<Relation>, Vec<Tuple>) {
        let mut relation = self.relations.iter().find(|r| r.oid == oid);
        let mut rows = oid as usize % 4 * 5;
        let committed = self.transactions.iter().filter(|t| t.commit_lsn < at);
        for step in committed.flat_map(|t| &t.steps) {
            let used: &[Arc<Relation>] = match step {
                Step::Row(row) => std::slice::from_ref(&row.relation),
                Step::Truncate { relations, .. } => relations,
            };
            for used in used.iter().filter(|r| r.oid == oid) {
                relation = Some(used);
                rows += 1;
            }
        }
        let relation = relation.expect("a table of the script").clone();
        let row = |n: usize| -> Tuple {
            let columns = relation.columns.iter();
            columns
                .map(|c| Value::Text(format!("{oid}-{n}-{}", c.name)))
                .collect()
        };
        let rows = (0..rows).map(row).collect();
        (relation, rows)
    }

    /// The number of events a correct pipeline stores.
    pub fn rows(&self) -> usize {
        self.transactions.iter().map(Transaction::events).sum()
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
        assert!(script.transactions.iter().any(|t| t.steps.is_empty()));
        assert!(script.transactions.iter().any(|t| t.steps.len() > 6));
        // Every table of the script is used.
        for relation in &script.relations {
            assert!(script
                .events()
                .iter()
                .any(|e| e.relation.oid == relation.oid));
        }
        assert_eq!(script.events().len(), script.rows());
    }

    /// The script has what the model of v0.5 added: every way the old row is sent, values
    /// that were not sent, TRUNCATE of one and of several tables, and definitions replaced
    /// by another one and by an equal one.
    #[test]
    fn the_script_covers_the_model() {
        let script = Script::generate(3, Shape::default());
        let events = script.events();
        let has = |wanted: &dyn Fn(&RowEvent) -> bool| events.iter().any(wanted);
        assert!(has(&|e| e.op == Op::Update && e.old == Old::None));
        assert!(has(&|e| e.op == Op::Update && matches!(e.old, Old::Key(_))));
        assert!(has(&|e| e.op == Op::Update && matches!(e.old, Old::Full(_))));
        assert!(has(&|e| e.op == Op::Delete && matches!(e.old, Old::Key(_))));
        assert!(has(&|e| e.op == Op::Delete && matches!(e.old, Old::Full(_))));
        assert!(has(&|e| matches!(e.op, Op::Truncate { .. })));
        assert!(has(&|e| e
            .new
            .iter()
            .flatten()
            .any(|v| *v == Value::Unchanged)));
        for kind in [
            Value::Null,
            Value::Bool(true),
            Value::Int(0),
            Value::Float(0.0),
        ] {
            let kind = std::mem::discriminant(&kind);
            assert!(has(&|e| e
                .new
                .iter()
                .flatten()
                .any(|v| std::mem::discriminant(v) == kind)));
        }
        assert!(script.transactions.iter().any(|t| t
            .steps
            .iter()
            .any(|s| matches!(s, Step::Truncate { relations, .. } if relations.len() > 1))));
        // Rows fit the definition they are sent with.
        for e in &events {
            for tuple in e.new.iter().chain(e.old.tuple()) {
                assert_eq!(tuple.len(), e.relation.columns.len());
            }
        }
        // A table whose definition was replaced: by other content, and by the same content
        // in another allocation.
        let mut changed = false;
        let mut repeated = false;
        for pair in events.windows(2) {
            let (a, b) = (&pair[0].relation, &pair[1].relation);
            if a.oid == b.oid && !Arc::ptr_eq(a, b) {
                changed |= a != b;
                repeated |= a == b;
            }
        }
        assert!(changed && repeated, "changed={changed} repeated={repeated}");
    }
}
