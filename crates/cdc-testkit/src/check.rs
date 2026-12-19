//! Checks what a run left behind against the script.
use crate::World;
use cdc_core::Lsn;
use std::collections::HashMap;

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
    /// I5 safe position: a position was reported before the sink had made it durable.
    ReportAhead { reported: Lsn, durable: Lsn },
    /// I6 bounded resources: more rows were held between source and sink than allowed.
    Unbounded { held: usize, limit: usize },
    /// Progress: the server was not told that everything is stored.
    Stalled { confirmed: Lsn, end: Lsn },
    /// One writer (S6): a pipeline opened the sink again after another one had replaced it.
    TookSinkBack { times: u32 },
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
            state.keep(events);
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
        for mode in [SinkMode::Transactional, SinkMode::Append] {
            assert_eq!(kinds(&correct(mode)), vec![]);
        }
    }

    #[test]
    fn repeats_with_the_same_content_pass() {
        let world = correct(SinkMode::Append);
        let again = world.state().store[3..9].to_vec();
        world.state().keep(again);
        assert_eq!(kinds(&world), vec![]);
    }

    #[test]
    fn detects_a_missing_event() {
        let world = correct(SinkMode::Transactional);
        let gone = world.state().store.remove(7);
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
        world.state().store.push(other);
        assert_eq!(kinds(&world), vec![Violation::Conflict { key }]);
    }

    #[test]
    fn detects_a_changed_order() {
        let world = correct(SinkMode::Transactional);
        world.state().store.swap(7, 8);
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
        world.state().store.push(made_up);
        assert_eq!(kinds(&world), vec![Violation::Unknown { key }]);

        let world = correct(SinkMode::Transactional);
        world.state().store[7].tx.as_mut().unwrap().xid += 1;
        let key = {
            let state = world.state();
            (state.store[7].position, state.store[7].index)
        };
        assert_eq!(kinds(&world), vec![Violation::Altered { key }]);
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
        let mut script = Script::generate(5, shape);
        while script.rows() <= LIMIT {
            script = Script::generate(script.rows() as u64 + 17, shape);
        }
        let rows = script.rows();
        let world = World::new(script, SinkMode::Transactional, 1);
        let (mut source, _sink) = FakeConnector::new(world.clone()).open(0).await.unwrap();
        // A keepalive, Begin, every row, Commit.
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
