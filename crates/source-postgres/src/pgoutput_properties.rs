//! Property tests of the pgoutput decoder (notes/v0.3-spec.md, completion condition 8).
//!
//! The decoder reads bytes that come over the network. Whatever they are, it must answer
//! with a change or an error: no panic, no state left half changed.
//! A failing case is shrunk and saved under `proptest-regressions/`; commit that file.
use crate::pgoutput::{testing, Decoder};
use cdc_core::{Change, Old, RowOp, Value as Cell};
use proptest::{collection::vec, prelude::*};
use std::collections::HashMap;

/// A column as the tests describe it: name, type oid, key flag.
type ColumnSpec = (String, u32, bool);

/// One pgoutput message, in a form the test can both encode and predict.
#[derive(Debug, Clone)]
enum Message {
    Begin(u32),
    Commit(u64, u64),
    Relation {
        oid: u32,
        schema: String,
        name: String,
        identity: u8,
        columns: Vec<ColumnSpec>,
    },
    Insert(u32, Vec<Cell>),
    /// The old tuple, if any, with its kind (`K` or `O`).
    Update(u32, Option<(u8, Vec<Cell>)>, Vec<Cell>),
    Delete(u32, u8, Vec<Cell>),
    /// Options and the tables.
    Truncate(u8, Vec<u32>),
    /// OID, schema, name.
    Type(u32, String, String),
    Origin(u64, String),
    Logical(String, Vec<u8>),
}

impl Message {
    fn encode(&self) -> Vec<u8> {
        use testing::{
            begin, commit, logical_message, origin, relation, row, truncate, tuple, type_message,
        };
        match self {
            Self::Begin(xid) => begin(*xid),
            Self::Commit(commit_lsn, end_lsn) => commit(*commit_lsn, *end_lsn),
            Self::Relation {
                oid,
                schema,
                name,
                identity,
                columns,
            } => {
                let columns: Vec<_> = columns
                    .iter()
                    .map(|(n, t, k)| (n.as_str(), *t, *k))
                    .collect();
                relation(*oid, schema, name, *identity, &columns)
            }
            Self::Insert(oid, new) => row(b'I', *oid, &[tuple(b'N', new)]),
            Self::Update(oid, old, new) => {
                let mut tuples = vec![];
                if let Some((kind, old)) = old {
                    tuples.push(tuple(*kind, old));
                }
                tuples.push(tuple(b'N', new));
                row(b'U', *oid, &tuples)
            }
            Self::Delete(oid, kind, old) => row(b'D', *oid, &[tuple(*kind, old)]),
            Self::Truncate(options, oids) => truncate(*options, oids),
            Self::Type(oid, schema, name) => type_message(*oid, schema, name),
            Self::Origin(lsn, name) => origin(*lsn, name),
            Self::Logical(prefix, content) => logical_message(prefix, content),
        }
    }
}

/// A name as PostgreSQL sends it: any text without a NUL byte.
fn name() -> impl Strategy<Value = String> {
    "[^\\x00]{0,12}"
}

fn cell() -> impl Strategy<Value = Cell> {
    prop_oneof![
        Just(Cell::Null),
        Just(Cell::Unchanged),
        ".{0,20}".prop_map(Cell::Text),
    ]
}

fn cells(columns: usize) -> impl Strategy<Value = Vec<Cell>> {
    vec(cell(), columns)
}

/// A few oids, so that messages often meet a relation that was announced, and sometimes not.
fn oid() -> impl Strategy<Value = u32> {
    prop_oneof![Just(16384u32), Just(16390), Just(1), Just(u32::MAX)]
}

/// Built-in types, types the server may have named, and one nobody names.
fn type_oid() -> impl Strategy<Value = u32> {
    prop_oneof![
        Just(20u32),
        Just(25),
        Just(1007),
        Just(16500),
        Just(16501),
        Just(99_999)
    ]
}

fn type_message() -> impl Strategy<Value = Message> {
    (
        prop_oneof![Just(16500u32), Just(16501), Just(20)],
        prop_oneof![Just(String::new()), name()],
        name(),
    )
        .prop_map(|(oid, schema, name)| Message::Type(oid, schema, name))
}

fn relation() -> impl Strategy<Value = Message> {
    (
        oid(),
        name(),
        name(),
        prop_oneof![Just(b'd'), Just(b'f'), Just(b'n'), Just(b'i')],
        vec((name(), type_oid(), any::<bool>()), 0..6),
    )
        .prop_map(|(oid, schema, name, identity, columns)| Message::Relation {
            oid,
            schema,
            name,
            identity,
            columns,
        })
}

fn old_kind() -> impl Strategy<Value = u8> {
    prop_oneof![Just(b'K'), Just(b'O')]
}

/// A row message with tuples of `columns` cells. The count may not fit the relation it
/// names; the model decides what the decoder must answer.
fn row() -> impl Strategy<Value = Message> {
    (0usize..6).prop_flat_map(|columns| {
        prop_oneof![
            (oid(), cells(columns)).prop_map(|(o, new)| Message::Insert(o, new)),
            (
                oid(),
                proptest::option::of((old_kind(), cells(columns))),
                cells(columns)
            )
                .prop_map(|(o, old, new)| Message::Update(o, old, new)),
            (oid(), old_kind(), cells(columns)).prop_map(|(o, k, old)| Message::Delete(o, k, old)),
        ]
    })
}

fn message() -> impl Strategy<Value = Message> {
    prop_oneof![
        2 => any::<u32>().prop_map(Message::Begin),
        2 => (any::<u64>(), any::<u64>()).prop_map(|(a, b)| Message::Commit(a, b)),
        3 => relation(),
        6 => row(),
        1 => (0u8..6, vec(oid(), 0..3)).prop_map(|(options, oids)| Message::Truncate(options, oids)),
        1 => type_message(),
        1 => (any::<u64>(), name()).prop_map(|(lsn, name)| Message::Origin(lsn, name)),
        1 => (name(), vec(any::<u8>(), 0..12)).prop_map(|(p, c)| Message::Logical(p, c)),
    ]
}

/// A relation as it was announced: schema, name, identity, columns, and the names its
/// column types had at that moment.
type Announced = (String, String, u8, Vec<ColumnSpec>, Vec<String>);

/// What the protocol says about a stream of messages, written without the decoder's code.
#[derive(Default)]
struct Model {
    in_txn: bool,
    relations: HashMap<u32, Announced>,
    /// Names the server gave to types.
    types: HashMap<u32, String>,
}

/// What the model expects from one message.
#[derive(Debug, PartialEq)]
enum Expected {
    Error,
    Nothing,
    Begin(u32),
    Commit(u64, u64),
    Row(u32, RowOp, Old, Option<Vec<Cell>>),
    Truncate(Vec<u32>, bool, bool),
}

impl Model {
    fn fits(&self, oid: u32, tuples: &[&Vec<Cell>]) -> bool {
        self.in_txn
            && self
                .relations
                .get(&oid)
                .is_some_and(|r| tuples.iter().all(|t| t.len() == r.3.len()))
    }

    fn apply(&mut self, message: &Message) -> Expected {
        match message {
            Message::Begin(_) if self.in_txn => Expected::Error,
            Message::Begin(xid) => {
                self.in_txn = true;
                Expected::Begin(*xid)
            }
            Message::Commit(..) if !self.in_txn => Expected::Error,
            Message::Commit(commit_lsn, end_lsn) => {
                self.in_txn = false;
                Expected::Commit(*commit_lsn, *end_lsn)
            }
            Message::Relation {
                oid,
                schema,
                name,
                identity,
                columns,
            } => {
                let types = columns.iter().map(|c| self.type_name(c.1)).collect();
                self.relations.insert(
                    *oid,
                    (
                        schema.clone(),
                        name.clone(),
                        *identity,
                        columns.clone(),
                        types,
                    ),
                );
                Expected::Nothing
            }
            Message::Type(oid, schema, name) => {
                let name = if schema.is_empty() {
                    name.clone()
                } else {
                    format!("{schema}.{name}")
                };
                self.types.insert(*oid, name);
                Expected::Nothing
            }
            Message::Origin(..) | Message::Logical(..) => Expected::Nothing,
            Message::Truncate(options, oids)
                if self.in_txn
                    && *options < 4
                    && !oids.is_empty()
                    && oids.iter().all(|oid| self.relations.contains_key(oid)) =>
            {
                Expected::Truncate(oids.clone(), options & 1 != 0, options & 2 != 0)
            }
            Message::Insert(oid, new) if self.fits(*oid, &[new]) => {
                Expected::Row(*oid, RowOp::Insert, Old::None, Some(new.clone()))
            }
            Message::Update(oid, old, new)
                if self.fits(*oid, &[new]) && old.iter().all(|(_, o)| self.fits(*oid, &[o])) =>
            {
                let old = match old {
                    None => Old::None,
                    Some((kind, cells)) => old_of(*kind, cells),
                };
                Expected::Row(*oid, RowOp::Update, old, Some(new.clone()))
            }
            Message::Delete(oid, kind, old) if self.fits(*oid, &[old]) => {
                Expected::Row(*oid, RowOp::Delete, old_of(*kind, old), None)
            }
            _ => Expected::Error,
        }
    }
}

impl Model {
    /// Built-in types have their names whatever the server says; the three the tests use
    /// are written out here, apart from the decoder's table.
    fn type_name(&self, oid: u32) -> String {
        match oid {
            20 => "int8".into(),
            25 => "text".into(),
            1007 => "_int4".into(),
            _ => self
                .types
                .get(&oid)
                .cloned()
                .unwrap_or_else(|| format!("oid:{oid}")),
        }
    }
}

fn old_of(kind: u8, cells: &[Cell]) -> Old {
    if kind == b'K' {
        Old::Key(cells.to_vec())
    } else {
        Old::Full(cells.to_vec())
    }
}

/// The decoder's answer in the model's terms, with the relation checked against the model.
fn observed(model: &Model, answer: anyhow::Result<Option<Change>>) -> Expected {
    match answer {
        Err(_) => Expected::Error,
        Ok(None) => Expected::Nothing,
        Ok(Some(Change::Begin { xid, final_lsn, .. })) => {
            assert_eq!(final_lsn, testing::FINAL_LSN);
            Expected::Begin(xid)
        }
        Ok(Some(Change::Commit {
            commit_lsn,
            end_lsn,
        })) => Expected::Commit(commit_lsn, end_lsn),
        Ok(Some(Change::Row {
            relation,
            op,
            old,
            new,
        })) => {
            // The row carries the definition that was announced last for its oid.
            let (schema, name, identity, columns, types) = &model.relations[&relation.oid];
            assert_eq!(
                (&relation.schema, &relation.name, relation.identity),
                (schema, name, *identity)
            );
            let seen: Vec<ColumnSpec> = relation
                .columns
                .iter()
                .map(|c| (c.name.clone(), c.type_oid, c.is_key))
                .collect();
            assert_eq!(&seen, columns);
            let names: Vec<String> = relation
                .columns
                .iter()
                .map(|c| c.type_name.clone())
                .collect();
            assert_eq!(&names, types);
            Expected::Row(relation.oid, op, old, new)
        }
        Ok(Some(Change::Truncate {
            relations,
            cascade,
            restart_identity,
        })) => Expected::Truncate(
            relations.iter().map(|r| r.oid).collect(),
            cascade,
            restart_identity,
        ),
        Ok(Some(other)) => panic!("the decoder does not produce {other:?}"),
    }
}

/// A decoder that has seen `messages`, and the model of the same.
fn after(messages: &[Message]) -> (Decoder, Model) {
    let (mut decoder, mut model) = (Decoder::default(), Model::default());
    for message in messages {
        let _ = decoder.decode(&message.encode());
        model.apply(message);
    }
    (decoder, model)
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(2000))]

    /// Bytes that are not pgoutput at all, in any state of the decoder.
    #[test]
    fn random_bytes_never_panic(
        history in vec(message(), 0..8),
        tag in prop_oneof![Just(b'B'), Just(b'C'), Just(b'R'), Just(b'I'), Just(b'U'), Just(b'D'), Just(b'T'), Just(b'Y'), Just(b'O'), Just(b'M'), any::<u8>()],
        rest in vec(any::<u8>(), 0..64),
    ) {
        let (mut decoder, _) = after(&history);
        let mut input = vec![tag];
        input.extend(rest);
        let _ = decoder.decode(&input);
    }

    /// Any stream of well-formed messages: the decoder answers each one as the protocol
    /// says, including the ones that are not allowed where they stand.
    #[test]
    fn follows_the_protocol(messages in vec(message(), 0..24)) {
        let (mut decoder, mut model) = (Decoder::default(), Model::default());
        for message in &messages {
            let expected = model.apply(message);
            let answer = observed(&model, decoder.decode(&message.encode()));
            prop_assert_eq!(answer, expected, "at {:?}", message);
            prop_assert_eq!(decoder.in_transaction(), model.in_txn);
        }
    }

    /// A message cut short or with bytes after its end is refused.
    #[test]
    fn wrong_length_is_an_error(
        history in vec(message(), 0..8),
        message in message(),
        cut in any::<prop::sample::Index>(),
        extra in vec(any::<u8>(), 1..8),
    ) {
        let (decoder, _) = after(&history);
        let bytes = message.encode();
        let short = &bytes[..cut.index(bytes.len())];
        prop_assert!(decoder.clone().decode(short).is_err(), "accepted {} of {} bytes", short.len(), bytes.len());
        let mut long = bytes.clone();
        long.extend(extra);
        prop_assert!(decoder.clone().decode(&long).is_err(), "accepted trailing bytes");
    }

    /// A well-formed message with some bytes changed: no panic, and a refused message
    /// leaves the decoder as it was.
    #[test]
    fn a_refused_message_changes_nothing(
        history in vec(message(), 0..8),
        message in message(),
        changes in vec((any::<prop::sample::Index>(), any::<u8>()), 0..4),
        extra in vec(any::<u8>(), 0..4),
    ) {
        let (mut decoder, _) = after(&history);
        let mut bytes = message.encode();
        for (at, value) in changes {
            let at = at.index(bytes.len());
            bytes[at] = value;
        }
        bytes.extend(extra);
        let before = decoder.clone();
        if decoder.decode(&bytes).is_err() {
            prop_assert_eq!(decoder, before);
        }
    }
}
