//! Checks what a run left behind against the script.
use crate::{
    sink::Numbering,
    world::{Mark, State},
    Schema, SinkMode, World,
};
use cdc_core::{Lsn, Op, Progress, Relation, RowEvent, Tuple, SNAPSHOT_INDEX};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
};

type Key = (Lsn, u64);

/// One way a run broke an invariant of notes/pg-row-dev-plan-spec.md.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Violation {
    /// I1 completeness: an event of the script is not stored.
    Missing { key: Key },
    /// I2 integrity: a stored event is not in the script, or the pipeline had to leave it
    /// out because a snapshot of its table showed it already,
    Unknown { key: Key },
    /// or differs from the script.
    Altered { key: Key },
    /// I3 order: without repeats, the stored order is not the script's order.
    OutOfOrder { key: Key, after: Key },
    /// I4 identifiable duplicates: two stored events share a key and differ.
    Conflict { key: Key },
    /// Stored once: a store that keeps a repeated event holds one twice, although events and
    /// position are stored together (`SinkMode::TransactionalLog`). A reader of that store
    /// gets the event twice and nothing told it to expect that.
    Twice { key: Key },
    /// I5 safe position: a position was reported before the sink had made it durable.
    ReportAhead { reported: Lsn, durable: Lsn },
    /// I6 bounded resources: more rows were held between source and sink than allowed.
    Unbounded { held: usize, limit: usize },
    /// Progress: the server was not told that everything is stored.
    Stalled { confirmed: Lsn, end: Lsn },
    /// One writer (S6): a pipeline opened the sink again after another one had replaced it.
    TookSinkBack { times: u32 },
    /// Schema versions (notes/v0.5-spec.md 3.4): a stored event points to a version that is
    /// not recorded, or that is not the definition the event came with,
    WrongVersion { key: Key },
    /// or a version of a table is recorded twice,
    VersionTwice { oid: u32, number: u32 },
    /// or the versions recorded for a table are not the ones its stored events made, one
    /// after the other: a transaction that was delivered again must not add one.
    Versions {
        oid: u32,
        recorded: usize,
        expected: usize,
    },
    /// What the pipeline said of its work (notes/v0.8-spec.md 3.2) is not what happened: it
    /// reported a commit beyond the position the sink holds.
    Measured { end: Lsn, checkpoint: Lsn },
    /// The snapshot of a table (notes/v0.7-spec.md 3.1) is not what the server showed, or
    /// its events and the sink's record of it do not fit each other.
    Snapshot { oid: u32, what: &'static str },
}

/// The schema versions a correct sink records for these events, and the number each event
/// points to.
pub(crate) fn numbered(events: &[RowEvent]) -> (Vec<u32>, Vec<Schema>) {
    let mut numbering = Numbering::default();
    let mut schemas = vec![];
    let numbers = events
        .iter()
        .map(|e| {
            let (number, made) = numbering.number(&e.relation, e.position);
            schemas.extend(made);
            number
        })
        .collect();
    (numbers, schemas)
}

/// One time the rows of a table were read: from a `SNAPSHOT_BEGIN` on.
struct Attempt<'a> {
    /// The position the snapshot was made at.
    at: Lsn,
    relation: &'a Arc<Relation>,
    rows: Vec<&'a Tuple>,
    /// Where its `SNAPSHOT_END` is stored.
    ended: Option<usize>,
}

/// The events without a transaction, by their places in the store: each stored once.
fn snapshots(state: &State, places: &[usize], violations: &mut Vec<Violation>) {
    let mut bad = |oid: u32, what: &'static str| {
        let found = Violation::Snapshot { oid, what };
        if !violations.contains(&found) {
            violations.push(found);
        }
    };
    let mut tables: BTreeMap<u32, Vec<Attempt>> = BTreeMap::new();
    // The events of one snapshot are numbered in the order they were stored.
    let mut serial: HashMap<Lsn, u64> = HashMap::new();
    for &place in places {
        let event = &state.store[place];
        let oid = event.relation.oid;
        let next = serial.entry(event.position).or_insert(SNAPSHOT_INDEX);
        if event.index != *next {
            bad(
                oid,
                "the numbers of a snapshot's events have a gap or go back",
            );
        }
        *next = event.index + 1;
        let at = event.position + 1;
        let attempts = tables.entry(oid).or_default();
        if event.op == Op::SnapshotBegin {
            attempts.push(Attempt {
                at,
                relation: &event.relation,
                rows: vec![],
                ended: None,
            });
            continue;
        }
        let open = attempts.last_mut();
        let Some(open) = open.filter(|a| a.ended.is_none() && a.at == at) else {
            bad(oid, "an event without a transaction outside a snapshot");
            continue;
        };
        if open.relation != &event.relation {
            bad(oid, "the definition of the table changes within a snapshot");
        }
        match (event.op, &event.new) {
            (Op::Read, Some(row)) => open.rows.push(row),
            (Op::SnapshotEnd, None) => open.ended = Some(place),
            _ => bad(
                oid,
                "an event without a transaction that is no part of a snapshot",
            ),
        }
    }

    for table in &state.snapshots {
        let oid = table.table.oid;
        let attempts = tables.remove(&oid).unwrap_or_default();
        // Whatever was read, also under a snapshot that was given up: rows the server
        // showed, each once.
        for attempt in &attempts {
            let (relation, rows) = state.script.table_at(oid, attempt.at);
            if &relation != attempt.relation {
                bad(
                    oid,
                    "the rows come with another definition than the table had",
                );
            }
            // A value has no hash; its text names it.
            let text = |row: &Tuple| format!("{row:?}");
            let shown: HashSet<String> = rows.iter().map(text).collect();
            let mut read = HashSet::new();
            for row in &attempt.rows {
                if !shown.contains(&text(row)) {
                    bad(oid, "a row the snapshot did not show");
                }
                if !read.insert(text(row)) {
                    bad(oid, "a row of the snapshot twice");
                }
            }
            if attempt.ended.is_some() && read.len() != rows.len() {
                bad(oid, "a snapshot ended without every row");
            }
        }
        let from = match table.progress {
            Progress::Done { from, .. } => from,
            // Given up: whatever was read of it was checked above.
            Progress::Withdrawn { .. } => continue,
            _ => {
                bad(oid, "the snapshot of the table is not done");
                continue;
            }
        };
        // The record names the last snapshot, and that one is whole.
        let last = attempts.last().filter(|a| a.at == from);
        let Some(end) = last.and_then(|a| a.ended) else {
            bad(oid, "the record says done, the events do not");
            continue;
        };
        // I3: the rows come before the changes that were made to them afterwards.
        let early = |e: &RowEvent| e.tx.is_some() && e.relation.oid == oid && e.position >= from;
        if state.store[..end].iter().any(early) {
            bad(
                oid,
                "a change of the table is stored before the rows of its snapshot",
            );
        }
    }
    for oid in tables.into_keys() {
        bad(oid, "events of a snapshot of a table without a record");
    }
}

/// `limit` is the number of rows the pipeline may hold between source and sink.
/// Call it when the run has had time to catch up without faults.
pub fn check(world: &World, limit: usize) -> Vec<Violation> {
    let state = world.state();
    // The stream starts where the slot was created, and leaves out of each table what the
    // snapshot of the table showed: what committed before the snapshot was made. A
    // transaction that committed exactly there is delivered.
    // A snapshot that is asked for later (`cdc snapshot`) cuts the changes of its table
    // in two: what the sink held when it was asked for stays, and what committed between
    // that position and the new snapshot is in the rows of that snapshot only.
    let spans: HashMap<u32, Vec<(Lsn, Lsn)>> = state
        .marks
        .iter()
        .map(|(oid, marks)| {
            let mut spans = vec![];
            let mut open = Some(state.slot_origin);
            for mark in marks {
                match (*mark, open) {
                    (Mark::Requested(at), Some(from)) => {
                        spans.push((from, at));
                        open = None;
                    }
                    (Mark::Requested(_), None) => {}
                    (Mark::Done(from), _) => open = Some(from),
                    (Mark::Withdrawn, None) => open = spans.pop().map(|(from, _)| from),
                    (Mark::Withdrawn, Some(_)) => {}
                }
            }
            spans.extend(open.map(|from| (from, Lsn::MAX)));
            (*oid, spans)
        })
        .collect();
    let delivered = |e: &RowEvent| {
        e.position >= state.slot_origin
            && spans.get(&e.relation.oid).is_none_or(|spans| {
                let within = |(from, until): &(Lsn, Lsn)| (*from..*until).contains(&e.position);
                spans.iter().any(within)
            })
    };
    let expected: Vec<RowEvent> = state.script.events();
    let expected: Vec<RowEvent> = expected.into_iter().filter(delivered).collect();
    let order: HashMap<Key, usize> = expected
        .iter()
        .enumerate()
        .map(|(n, e)| ((e.position, e.index), n))
        .collect();
    let mut violations = vec![];

    // First stored event of each key, by position in the script.
    let mut first: HashMap<Key, usize> = HashMap::new();
    let mut last: Option<(usize, Key)> = None;
    // The places of the events of snapshots.
    let mut read = vec![];
    for (at, event) in state.store.iter().enumerate() {
        let key = (event.position, event.index);
        if let Some(&earlier) = first.get(&key) {
            if state.store[earlier] != *event {
                violations.push(Violation::Conflict { key });
            } else if state.mode == SinkMode::TransactionalLog {
                violations.push(Violation::Twice { key });
            }
            continue;
        }
        first.insert(key, at);
        if event.tx.is_none() {
            read.push(at);
            continue;
        }
        let Some(&n) = order.get(&key) else {
            violations.push(Violation::Unknown { key });
            continue;
        };
        if expected[n] != *event {
            violations.push(Violation::Altered { key });
        }
        if let Some((previous, after)) = last {
            if n < previous {
                violations.push(Violation::OutOfOrder { key, after });
                continue;
            }
        }
        last = Some((n, key));
    }
    for event in &expected {
        let key = (event.position, event.index);
        if !first.contains_key(&key) {
            violations.push(Violation::Missing { key });
        }
    }
    snapshots(&state, &read, &mut violations);

    // Every stored event points to a recorded version that is its definition.
    let mut recorded: HashMap<(u32, u32), &Schema> = HashMap::new();
    for schema in &state.schemas {
        let at = (schema.relation.oid, schema.number);
        if recorded.insert(at, schema).is_some() {
            violations.push(Violation::VersionTwice {
                oid: at.0,
                number: at.1,
            });
        }
    }
    let mut wrong = HashSet::new();
    for (event, number) in state.store.iter().zip(&state.versions) {
        let version = recorded.get(&(event.relation.oid, *number));
        if version.is_none_or(|v| v.relation != event.relation) {
            wrong.insert((event.position, event.index));
        }
    }
    // Where events and position are stored together, a transaction is stored once, and the
    // versions are exactly those the stored events make, with the same numbers. The events
    // of one table are stored in the order of their keys: the rows of a snapshot before
    // the changes that committed after it, and those in the script's order. A log may hold
    // a transaction twice, with an older definition after a newer one, which is a version
    // of its own by the rule.
    if state.mode.atomic() {
        let known = |(key, at): (&Key, &usize)| {
            let stored = state.store[*at].tx.is_none() || order.contains_key(key);
            stored.then_some((*key, *at))
        };
        let mut places: Vec<(Key, usize)> = first.iter().filter_map(known).collect();
        places.sort_unstable();
        let stored: Vec<RowEvent> = places
            .iter()
            .map(|(_, at)| state.store[*at].clone())
            .collect();
        let (numbers, schemas) = numbered(&stored);
        for ((key, at), number) in places.iter().zip(numbers) {
            if state.versions[*at] != number {
                wrong.insert(*key);
            }
        }
        let of = |all: &[Schema], oid: u32| -> Vec<Schema> {
            let of_table = all.iter().filter(|s| s.relation.oid == oid);
            of_table.cloned().collect()
        };
        let mut tables: Vec<u32> = state.schemas.iter().map(|s| s.relation.oid).collect();
        tables.extend(schemas.iter().map(|s| s.relation.oid));
        tables.sort_unstable();
        tables.dedup();
        for oid in tables {
            let (recorded, expected) = (of(&state.schemas, oid), of(&schemas, oid));
            if recorded != expected {
                violations.push(Violation::Versions {
                    oid,
                    recorded: recorded.len(),
                    expected: expected.len(),
                });
            }
        }
    }
    let mut wrong: Vec<Key> = wrong.into_iter().collect();
    wrong.sort_unstable();
    violations.extend(wrong.into_iter().map(|key| Violation::WrongVersion { key }));

    if state.taken_back > 0 {
        violations.push(Violation::TookSinkBack {
            times: state.taken_back,
        });
    }
    for &(reported, durable) in &state.reports_ahead {
        violations.push(Violation::ReportAhead { reported, durable });
    }
    if state.max_in_flight > limit {
        violations.push(Violation::Unbounded {
            held: state.max_in_flight,
            limit,
        });
    }
    let end = state.script.last_end();
    if state.confirmed < end {
        violations.push(Violation::Stalled {
            confirmed: state.confirmed,
            end,
        });
    }
    // A commit is reported when the sink said that it is durable, and the sink's position
    // never moves back (S3).
    for measured in &state.measured {
        if let cdc_core::Measured::Committed { end, .. } = measured {
            if *end > state.checkpoint.max(state.durable) {
                violations.push(Violation::Measured {
                    end: *end,
                    checkpoint: state.checkpoint,
                });
            }
        }
    }
    violations
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{FakeConnector, Script, Shape, SinkMode};
    use cdc_core::{snapshot_position, Advance, Connector, Durable, Old, Source, TableId, Value};

    const LIMIT: usize = 1030;

    /// A world as a correct run leaves it.
    fn correct(mode: SinkMode) -> World {
        let world = World::new(Script::generate(5, Shape::default()), mode, 1);
        {
            let mut state = world.state();
            let events = state.script.events();
            let end = state.script.last_end();
            let (numbers, schemas) = numbered(&events);
            state.keep(events.into_iter().zip(numbers), schemas);
            state.committed(end, 0);
            state.confirm(end);
        }
        world
    }

    fn kinds(world: &World) -> Vec<Violation> {
        check(world, LIMIT)
    }

    #[test]
    fn a_correct_run_passes() {
        for mode in SinkMode::ALL {
            assert_eq!(kinds(&correct(mode)), vec![]);
        }
    }

    #[test]
    fn detects_an_event_stored_twice_where_nothing_drops_it() {
        let world = correct(SinkMode::TransactionalLog);
        let again = {
            let state = world.state();
            (state.store[7].clone(), state.versions[7])
        };
        let key = (again.0.position, again.0.index);
        world.state().keep([again], []);
        assert_eq!(kinds(&world), vec![Violation::Twice { key }]);
    }

    #[test]
    fn repeats_with_the_same_content_pass() {
        let world = correct(SinkMode::Append);
        let again = {
            let state = world.state();
            let events = state.store[3..9].iter().cloned();
            events
                .zip(state.versions[3..9].to_vec())
                .collect::<Vec<_>>()
        };
        world.state().keep(again, []);
        assert_eq!(kinds(&world), vec![]);
    }

    #[test]
    fn detects_a_missing_event() {
        let world = correct(SinkMode::Transactional);
        let gone = world.state().store.remove(7);
        world.state().versions.remove(7);
        assert_eq!(
            kinds(&world),
            vec![Violation::Missing {
                key: (gone.position, gone.index)
            }]
        );
    }

    #[test]
    fn detects_a_repeat_with_other_content() {
        let world = correct(SinkMode::Append);
        let mut other = world.state().store[7].clone();
        other.new = Some(vec![Value::Null]);
        let key = (other.position, other.index);
        let version = world.state().versions[7];
        world.state().keep([(other, version)], []);
        assert_eq!(kinds(&world), vec![Violation::Conflict { key }]);
    }

    #[test]
    fn detects_a_changed_order() {
        let world = correct(SinkMode::Transactional);
        world.state().store.swap(7, 8);
        world.state().versions.swap(7, 8);
        let (moved, after) = {
            let state = world.state();
            let key = |n: usize| (state.store[n].position, state.store[n].index);
            (key(8), key(7))
        };
        assert_eq!(
            kinds(&world),
            vec![Violation::OutOfOrder { key: moved, after }]
        );
    }

    #[test]
    fn detects_an_event_that_never_happened() {
        let world = correct(SinkMode::Transactional);
        let mut made_up = world.state().store[7].clone();
        made_up.index = 9_000_000;
        let key = (made_up.position, made_up.index);
        let version = world.state().versions[7];
        world.state().keep([(made_up, version)], []);
        assert_eq!(kinds(&world), vec![Violation::Unknown { key }]);

        let world = correct(SinkMode::Transactional);
        world.state().store[7].tx.as_mut().unwrap().xid += 1;
        let key = {
            let state = world.state();
            (state.store[7].position, state.store[7].index)
        };
        assert_eq!(kinds(&world), vec![Violation::Altered { key }]);
    }

    /// A table whose definition was replaced by another one in the script, with the
    /// place of the first event stored with its second version.
    fn replaced(world: &World) -> (u32, usize) {
        let state = world.state();
        let second = state.schemas.iter().find(|s| s.number == 2).unwrap();
        let oid = second.relation.oid;
        let mut stored = state.store.iter().zip(&state.versions);
        let at = stored
            .position(|(e, n)| e.relation.oid == oid && *n == 2)
            .unwrap();
        (oid, at)
    }

    #[test]
    fn detects_an_event_that_points_to_another_version() {
        for mode in [SinkMode::Transactional, SinkMode::Append] {
            let world = correct(mode);
            let (_, at) = replaced(&world);
            let key = {
                let mut state = world.state();
                state.versions[at] = 1;
                (state.store[at].position, state.store[at].index)
            };
            assert_eq!(kinds(&world), vec![Violation::WrongVersion { key }]);
            // A version that is not recorded at all.
            world.state().versions[at] = 99;
            assert_eq!(kinds(&world), vec![Violation::WrongVersion { key }]);
        }
    }

    #[test]
    fn detects_a_version_made_for_a_transaction_that_was_delivered_again() {
        // What a sink would do that numbered the definition of a transaction it has
        // stored already: the first definition again, as one more version.
        let world = correct(SinkMode::Transactional);
        let (oid, _) = replaced(&world);
        let (recorded, again) = {
            let state = world.state();
            let of_table = || state.schemas.iter().filter(|s| s.relation.oid == oid);
            let mut again = of_table().next().unwrap().clone();
            again.number = of_table().count() as u32 + 1;
            (of_table().count(), again)
        };
        world.state().schemas.push(again.clone());
        let found = Violation::Versions {
            oid,
            recorded: recorded + 1,
            expected: recorded,
        };
        assert_eq!(kinds(&world), vec![found]);
        // The same number twice.
        world.state().schemas.pop();
        let twice = world.state().schemas[0].clone();
        world.state().schemas.push(twice.clone());
        let found = kinds(&world);
        assert!(found.contains(&Violation::VersionTwice {
            oid: twice.relation.oid,
            number: twice.number
        }));
        // A version that is missing: its events point to nothing.
        let world = correct(SinkMode::Transactional);
        world
            .state()
            .schemas
            .retain(|s| s.relation.oid != oid || s.number != 2);
        let found = kinds(&world);
        assert!(found
            .iter()
            .any(|v| matches!(v, Violation::Versions { oid: o, .. } if *o == oid)));
        assert!(found
            .iter()
            .any(|v| matches!(v, Violation::WrongVersion { .. })));
    }

    #[tokio::test(start_paused = true)]
    async fn detects_a_position_reported_too_early() {
        let world = correct(SinkMode::Transactional);
        let durable = world.state().durable;
        let (mut source, _sink) = FakeConnector::new(world.clone()).open(0).await.unwrap();
        source.report(Durable {
            lsn: durable,
            with_events: true,
        });
        assert_eq!(kinds(&world), vec![]);
        source.report(Durable {
            lsn: durable + 1,
            with_events: true,
        });
        assert_eq!(
            kinds(&world),
            vec![Violation::ReportAhead {
                reported: durable + 1,
                durable
            }]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn detects_rows_piling_up() {
        // A pipeline that keeps reading while its sink takes nothing.
        let shape = Shape {
            transactions: 1,
            rows: 2 * LIMIT as u64,
            big_one_in: 0,
            big_rows: 0,
        };
        // Counted in changes: a TRUNCATE of several tables is one of them.
        let changes = |script: &Script| script.transactions[0].steps.len();
        let mut script = Script::generate(5, shape);
        while changes(&script) <= LIMIT {
            script = Script::generate(changes(&script) as u64 + 17, shape);
        }
        let rows = changes(&script);
        let world = World::new(script, SinkMode::Transactional, 1);
        let (mut source, _sink) = FakeConnector::new(world.clone()).open(0).await.unwrap();
        // A keepalive, Begin, every change, Commit.
        for _ in 0..rows + 3 {
            source.next().await.unwrap();
        }
        let held = kinds(&world).into_iter().find_map(|v| match v {
            Violation::Unbounded { held, limit } => Some((held, limit)),
            _ => None,
        });
        assert_eq!(held, Some((rows, LIMIT)));
    }

    /// A world as a correct first start leaves it: the slot created, every table read in
    /// chunks of three rows under one snapshot, then the stream.
    fn snapshotted(mode: SinkMode) -> World {
        let world = World::new(Script::generate(5, Shape::default()), mode, 1);
        world.unstarted(None, 3);
        {
            let mut state = world.state();
            let slot = state.create_slot();
            state.committed(slot, 0);
            let at = state.take_snapshot();
            let tables: Vec<TableId> = state
                .script
                .relations
                .iter()
                .map(|r| TableId::of(r))
                .collect();
            state.advanced(
                &Advance::Requested {
                    tables: tables.clone(),
                },
                0,
            );
            let mut events = vec![];
            let mut event = |relation: &Arc<Relation>, op, new| {
                events.push(RowEvent {
                    position: snapshot_position(at),
                    index: SNAPSHOT_INDEX + events.len() as u64,
                    lsn: at,
                    tx: None,
                    relation: relation.clone(),
                    op,
                    old: Old::None,
                    new,
                });
                SNAPSHOT_INDEX + events.len() as u64
            };
            for table in tables {
                let oid = table.oid;
                let (relation, rows) = state.script.table_at(oid, at);
                let next_index = event(&relation, Op::SnapshotBegin, None);
                let begun = Advance::Begun {
                    table,
                    at,
                    next_index,
                };
                state.advanced(&begun, 1);
                for (chunk, rows) in rows.chunks(3).enumerate() {
                    let mut next_index = 0;
                    for row in rows {
                        next_index = event(&relation, Op::Read, Some(row.clone()));
                    }
                    let chunk = chunk as u32;
                    state.advanced(
                        &Advance::Chunk {
                            oid,
                            chunk,
                            next_index,
                        },
                        rows.len(),
                    );
                }
                let next_index = event(&relation, Op::SnapshotEnd, None);
                state.advanced(&Advance::Finished { oid, next_index }, 1);
            }
            // What committed at or after the snapshot's position.
            let stream = state.script.events();
            events.extend(stream.into_iter().filter(|e| e.position >= at));
            let end = state.script.last_end();
            let (numbers, schemas) = numbered(&events);
            state.keep(events.into_iter().zip(numbers), schemas);
            state.committed(end, 0);
            state.confirm(end);
        }
        world
    }

    /// The place of the first stored event that is this.
    fn place(world: &World, wanted: impl Fn(&RowEvent) -> bool) -> usize {
        world.state().store.iter().position(wanted).unwrap()
    }

    fn remove(world: &World, at: usize) -> RowEvent {
        let mut state = world.state();
        state.versions.remove(at);
        state.store.remove(at)
    }

    fn snapshot(found: &[Violation]) -> Vec<&'static str> {
        let what = |v: &Violation| match v {
            Violation::Snapshot { what, .. } => Some(*what),
            _ => None,
        };
        found.iter().filter_map(what).collect()
    }

    #[test]
    fn a_correct_snapshot_passes() {
        for mode in [SinkMode::Transactional, SinkMode::TransactionalLog] {
            let world = snapshotted(mode);
            assert_eq!(kinds(&world), vec![]);
            let state = world.state();
            let rows = state.store.iter().filter(|e| e.op == Op::Read).count();
            assert!(rows > 20, "{rows}");
            // Changes the snapshot showed are in the script and not in the store.
            assert!(state.store.len() - rows < state.script.rows());
        }
    }

    #[test]
    fn detects_a_snapshot_that_is_not_what_the_server_showed() {
        // A row is missing: the numbers have a gap, and the table ends without it.
        let world = snapshotted(SinkMode::Transactional);
        remove(&world, place(&world, |e| e.op == Op::Read));
        let found = kinds(&world);
        assert!(
            snapshot(&found).contains(&"a snapshot ended without every row"),
            "{found:?}"
        );
        assert!(
            snapshot(&found).contains(&"the numbers of a snapshot's events have a gap or go back")
        );

        // A row that the server did not show at that position, in the place of one it did.
        let world = snapshotted(SinkMode::Transactional);
        let at = place(&world, |e| e.op == Op::Read);
        world.state().store[at].new = Some(vec![Value::Text("made up".into())]);
        let found = kinds(&world);
        assert!(
            snapshot(&found).contains(&"a row the snapshot did not show"),
            "{found:?}"
        );

        // The same row under two numbers.
        let world = snapshotted(SinkMode::Transactional);
        let at = place(&world, |e| e.op == Op::Read);
        let row = world.state().store[at].new.clone();
        let other = {
            let state = world.state();
            let same_table =
                |e: &RowEvent| e.op == Op::Read && e.relation == state.store[at].relation;
            at + 1 + state.store[at + 1..].iter().position(same_table).unwrap()
        };
        world.state().store[other].new = row;
        let found = kinds(&world);
        assert!(
            snapshot(&found).contains(&"a row of the snapshot twice"),
            "{found:?}"
        );
    }

    #[test]
    fn detects_markers_and_a_record_that_do_not_fit() {
        // No end.
        let world = snapshotted(SinkMode::Transactional);
        remove(&world, place(&world, |e| e.op == Op::SnapshotEnd));
        let found = kinds(&world);
        assert!(
            snapshot(&found).contains(&"the record says done, the events do not"),
            "{found:?}"
        );

        // No beginning: the rows belong to nothing.
        let world = snapshotted(SinkMode::Transactional);
        remove(&world, place(&world, |e| e.op == Op::SnapshotBegin));
        let found = kinds(&world);
        assert!(snapshot(&found).contains(&"an event without a transaction outside a snapshot"));

        // The record names another position than the events.
        let world = snapshotted(SinkMode::Transactional);
        if let Progress::Done { from, .. } = &mut world.state().snapshots[0].progress {
            *from += 8;
        }
        let found = kinds(&world);
        assert!(
            snapshot(&found).contains(&"the record says done, the events do not"),
            "{found:?}"
        );

        // The record is gone, or not finished.
        let world = snapshotted(SinkMode::Transactional);
        let gone = world.state().snapshots.remove(0);
        let found = kinds(&world);
        assert!(snapshot(&found).contains(&"events of a snapshot of a table without a record"));
        world.state().snapshots.push(cdc_core::TableProgress {
            table: gone.table,
            progress: Progress::PENDING,
        });
        let found = kinds(&world);
        assert!(
            snapshot(&found).contains(&"the snapshot of the table is not done"),
            "{found:?}"
        );
    }

    #[test]
    fn detects_changes_the_snapshot_showed_and_changes_before_its_rows() {
        // An event that committed before the snapshot of its table was made.
        let world = snapshotted(SinkMode::Transactional);
        let early = {
            let state = world.state();
            let from = |oid: u32| match state.snapshots.iter().find(|t| t.table.oid == oid) {
                Some(cdc_core::TableProgress {
                    progress: Progress::Done { from, .. },
                    ..
                }) => *from,
                _ => unreachable!(),
            };
            let events = state.script.events();
            let early = events
                .into_iter()
                .find(|e| e.position < from(e.relation.oid));
            early.expect("the snapshot is not at the start of the script")
        };
        let key = (early.position, early.index);
        let (number, schemas) = {
            let state = world.state();
            let (numbers, schemas) = numbered(std::slice::from_ref(&early));
            let known = state.schemas.iter().any(|s| s.relation == early.relation);
            (numbers[0], if known { vec![] } else { schemas })
        };
        world.state().keep([(early, number)], schemas);
        assert!(kinds(&world).contains(&Violation::Unknown { key }));

        // A change of a table in front of the rows it was made to.
        let world = snapshotted(SinkMode::Transactional);
        let (change, end) = {
            let state = world.state();
            let change = state.store.iter().position(|e| e.tx.is_some()).unwrap();
            let oid = state.store[change].relation.oid;
            let end = |e: &RowEvent| e.op == Op::SnapshotEnd && e.relation.oid == oid;
            (change, state.store.iter().position(end).unwrap())
        };
        {
            let mut state = world.state();
            let moved = state.store.remove(change);
            let version = state.versions.remove(change);
            state.store.insert(end, moved);
            state.versions.insert(end, version);
        }
        let found = kinds(&world);
        let early = "a change of the table is stored before the rows of its snapshot";
        assert!(snapshot(&found).contains(&early), "{found:?}");
    }

    #[test]
    fn detects_a_server_that_was_not_told() {
        let world = correct(SinkMode::Transactional);
        let (confirmed, end) = {
            let mut state = world.state();
            state.confirmed -= 1;
            (state.confirmed, state.script.last_end())
        };
        assert_eq!(kinds(&world), vec![Violation::Stalled { confirmed, end }]);
    }
}
