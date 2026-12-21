//! Numbering the versions of each table's schema (notes/v0.5-spec.md 3.4), the same way
//! in every sink (notes/v0.6-spec.md 3.6).
//!
//! A sink reads the newest version of every table when it opens and decides from then on
//! in memory, without asking its store. A version made in a sink transaction belongs to
//! that transaction: it is kept when the transaction commits and forgotten when it does not.
use crate::{Lsn, Relation};
use std::{collections::HashMap, sync::Arc};

/// Whether two definitions are the same version of a table: what the server sent is equal.
/// The names of types are not compared; for built-in types they come from a table in this
/// program, and correcting that table must not make new versions.
pub fn same_schema(a: &Relation, b: &Relation) -> bool {
    a.oid == b.oid
        && a.schema == b.schema
        && a.name == b.name
        && a.identity == b.identity
        && a.columns.len() == b.columns.len()
        && a.columns.iter().zip(&b.columns).all(|(x, y)| {
            x.name == y.name
                && x.type_oid == y.type_oid
                && x.type_mod == y.type_mod
                && x.is_key == y.is_key
        })
}

#[derive(Clone)]
struct Version {
    relation: Arc<Relation>,
    number: i32,
}

/// A version that the open sink transaction has to store.
pub struct NewVersion {
    pub relation: Arc<Relation>,
    pub number: i32,
    /// The transaction whose event used it first.
    pub first: Lsn,
}

#[derive(Default)]
pub struct Versions {
    /// The newest version of each table, as of the last commit.
    stored: HashMap<u32, Version>,
    /// Versions made in the open sink transaction.
    made: HashMap<u32, Version>,
    /// Of `made`, what has not been sent to the server yet.
    unsent: Vec<NewVersion>,
}

impl Versions {
    /// `newest`: the newest stored version of each table.
    pub fn new(newest: impl IntoIterator<Item = (Relation, i32)>) -> Self {
        let stored = newest
            .into_iter()
            .map(|(relation, number)| {
                let oid = relation.oid;
                let relation = Arc::new(relation);
                (oid, Version { relation, number })
            })
            .collect();
        Self {
            stored,
            ..Self::default()
        }
    }

    pub fn tables(&self) -> usize {
        self.stored.len()
    }

    /// The number of the version `relation` is. A definition that differs from the newest
    /// version of its table is a new version, also when it equals an older one: the numbers
    /// follow time. `first` is the transaction of the event that asks.
    pub fn number(&mut self, relation: &Arc<Relation>, first: Lsn) -> i32 {
        let newest = match self.made.get_mut(&relation.oid) {
            Some(made) => Some(made),
            None => self.stored.get_mut(&relation.oid),
        };
        let number = match newest {
            Some(newest) if Arc::ptr_eq(&newest.relation, relation) => return newest.number,
            Some(newest) if same_schema(&newest.relation, relation) => {
                // The same content in another allocation, as after a restart: remember
                // this one, so that the next row is recognised without comparing.
                newest.relation = relation.clone();
                return newest.number;
            }
            Some(newest) => newest.number + 1,
            None => 1,
        };
        let relation = relation.clone();
        self.made.insert(
            relation.oid,
            Version {
                relation: relation.clone(),
                number,
            },
        );
        self.unsent.push(NewVersion {
            relation,
            number,
            first,
        });
        number
    }

    /// The versions to store before the next events are stored.
    pub fn take_unsent(&mut self) -> Vec<NewVersion> {
        std::mem::take(&mut self.unsent)
    }

    /// The sink transaction committed.
    pub fn committed(&mut self) {
        debug_assert!(
            self.unsent.is_empty(),
            "committed without storing a version"
        );
        self.stored.extend(self.made.drain());
    }

    /// The sink transaction did not commit: its versions go with it and their numbers are
    /// free again.
    pub fn rolled_back(&mut self) {
        self.made.clear();
        self.unsent.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Column;

    fn table(oid: u32, columns: &[&str]) -> Arc<Relation> {
        Arc::new(Relation {
            oid,
            schema: "public".into(),
            name: format!("t{oid}"),
            identity: b'd',
            columns: columns
                .iter()
                .map(|name| Column {
                    name: (*name).into(),
                    type_oid: 25,
                    type_name: "text".into(),
                    type_mod: -1,
                    is_key: *name == "id",
                })
                .collect(),
        })
    }

    fn sent(versions: &mut Versions) -> Vec<(u32, i32, Lsn)> {
        versions
            .take_unsent()
            .iter()
            .map(|v| (v.relation.oid, v.number, v.first))
            .collect()
    }

    #[test]
    fn numbers_start_at_one_for_each_table_and_are_stored_once() {
        let mut v = Versions::default();
        let (a, b) = (table(1, &["id"]), table(2, &["id"]));
        assert_eq!(v.number(&a, 10), 1);
        assert_eq!(v.number(&a, 20), 1);
        assert_eq!(v.number(&b, 20), 1);
        assert_eq!(sent(&mut v), [(1, 1, 10), (2, 1, 20)]);
        // The same definition again, before and after the commit: nothing to store.
        assert_eq!(v.number(&a, 30), 1);
        v.committed();
        assert_eq!(v.number(&a, 40), 1);
        assert_eq!(v.number(&table(1, &["id"]), 40), 1, "equal content");
        assert!(sent(&mut v).is_empty());
        assert_eq!(v.tables(), 2);
    }

    #[test]
    fn a_definition_that_comes_back_is_a_new_version() {
        let mut v = Versions::default();
        let (a, b) = (table(1, &["id"]), table(1, &["id", "note"]));
        assert_eq!(v.number(&a, 10), 1);
        assert_eq!(v.number(&b, 20), 2);
        // In the same sink transaction and after it: the numbers follow time.
        assert_eq!(v.number(&a, 30), 3);
        assert_eq!(sent(&mut v), [(1, 1, 10), (1, 2, 20), (1, 3, 30)]);
        v.committed();
        assert_eq!(v.number(&b, 40), 4);
        assert_eq!(v.number(&b, 50), 4);
        assert_eq!(sent(&mut v), [(1, 4, 40)]);
    }

    #[test]
    fn a_transaction_that_is_rolled_back_takes_its_versions_with_it() {
        let mut v = Versions::default();
        let (a, b) = (table(1, &["id"]), table(1, &["id", "note"]));
        assert_eq!(v.number(&a, 10), 1);
        sent(&mut v);
        v.committed();

        // Sent or not, a version of a transaction that did not commit is not there.
        assert_eq!(v.number(&b, 20), 2);
        sent(&mut v);
        assert_eq!(v.number(&a, 30), 3);
        v.rolled_back();
        assert!(sent(&mut v).is_empty());
        // The source sends the transactions again: the same numbers.
        assert_eq!(v.number(&b, 20), 2);
        assert_eq!(v.number(&a, 30), 3);
        assert_eq!(sent(&mut v), [(1, 2, 20), (1, 3, 30)]);
    }

    #[test]
    fn a_reopened_sink_goes_on_from_what_is_stored() {
        let stored = Arc::try_unwrap(table(1, &["id", "note"])).unwrap();
        let mut v = Versions::new([(stored, 7)]);
        assert_eq!(v.tables(), 1);
        // What the source sends first after a restart is the definition it has now.
        assert_eq!(v.number(&table(1, &["id", "note"]), 10), 7);
        assert!(sent(&mut v).is_empty());
        assert_eq!(v.number(&table(1, &["id"]), 20), 8);
        assert_eq!(v.number(&table(2, &["id"]), 20), 1);
        assert_eq!(sent(&mut v), [(1, 8, 20), (2, 1, 20)]);
    }
}
