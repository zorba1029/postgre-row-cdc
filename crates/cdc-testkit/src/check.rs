//! Checks what a run left behind against the script.
use crate::{sink::Numbering, Schema, SinkMode, World};
use cdc_core::{Lsn, RowEvent};
use std::collections::{HashMap, HashSet};

type Key = (Lsn, u32);

/// One way a run broke an invariant of notes/pg-row-dev-plan-spec.md.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Violation {
    /// I1 completeness: an event of the script is not stored.
    Missing { key: Key },
    /// I2 integrity: a stored event is not in the script,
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

/// `limit` is the number of rows the pipeline may hold between source and sink.
/// Call it when the run has had time to catch up without faults.
pub fn check(world: &World, limit: usize) -> Vec<Violation> {
    let state = world.state();
    let expected = state.script.events();
    let order: HashMap<Key, usize> = expected
        .iter()
        .enumerate()
        .map(|(n, e)| ((e.position, e.index), n))
        .collect();
    let mut violations = vec![];

    // First stored event of each key, by position in the script.
    let mut first: HashMap<Key, usize> = HashMap::new();
    let mut last: Option<(usize, Key)> = None;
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
    // versions are exactly those the stored events make in the script's order, with the
    // same numbers. A log may hold a transaction twice, with an older definition after a
    // newer one, which is a version of its own by the rule.
    if state.mode.atomic() {
        let stored: Vec<RowEvent> = expected
            .iter()
            .filter(|e| first.contains_key(&(e.position, e.index)))
            .cloned()
            .collect();
        let (numbers, schemas) = numbered(&stored);
        for (event, number) in stored.iter().zip(numbers) {
            let key = (event.position, event.index);
            if state.versions[first[&key]] != number {
                wrong.insert(key);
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
    violations
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{FakeConnector, Script, Shape, SinkMode};
    use cdc_core::{Connector, Durable, Source, Value};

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
