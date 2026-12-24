//! The real pipeline (`cdc-engine`) against the in-memory source and sink.
use cdc_engine::{supervisor, Settings};
use cdc_testkit::{
    check, FakeConnector, Faults, Record, Script, Shape, SinkMode, Violation, World,
};
use std::time::Duration;

/// The mailbox (1,024) plus the change each actor holds in its hands.
const LIMIT: usize = 1026;
const MODES: [SinkMode; 3] = SinkMode::ALL;

fn world(seed: u64, mode: SinkMode) -> World {
    World::new(Script::generate(seed, Shape::default()), mode, seed)
}

/// Runs until the server knows that everything is stored, then asks for a stop.
/// Virtual time: an hour passes in an instant when nothing else is left to do.
async fn run_until_caught_up(world: &World, seed: u64) -> Vec<Violation> {
    run_with(world, Settings::default(), seed).await
}

async fn run_with(world: &World, settings: Settings, seed: u64) -> Vec<Violation> {
    let caught_up = async {
        while !world.caught_up() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    let mut connector = FakeConnector::new(world.clone());
    let run = supervisor::run(&mut connector, settings, false, seed, caught_up);
    match tokio::time::timeout(Duration::from_secs(3600), run).await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => panic!("seed {seed}: pipeline failed: {e:#}"),
        Err(_) => panic!("seed {seed}: not caught up after an hour"),
    }
    check(world, LIMIT)
}

#[tokio::test(start_paused = true)]
async fn stores_the_script_in_one_pass() {
    for mode in MODES {
        for seed in 1..=10 {
            let world = world(seed, mode);
            let mut connector = FakeConnector::new(world.clone());
            supervisor::run(
                &mut connector,
                Settings::default(),
                true,
                seed,
                std::future::pending(),
            )
            .await
            .unwrap();
            assert_eq!(check(&world, LIMIT), vec![], "{mode:?} seed {seed}");
            // Nothing was received twice.
            let state = world.state();
            assert_eq!(state.store.len(), state.script.rows());
        }
    }
}

#[tokio::test(start_paused = true)]
async fn survives_lost_connections_and_failed_commits() {
    let faults = Faults {
        // A transaction must arrive whole on one connection, so a fault per call has to be
        // rare enough for the largest transaction (2,500 rows) to get through.
        source_lost: 20_000,
        report_delayed: 3,
        write_fails: 30_000,
        commit_fails: 40,
        commit_unconfirmed: 40,
        connect_fails: 5,
        max_delay_ms: 30,
        ..Faults::default()
    };
    for mode in MODES {
        for seed in 1..=25 {
            let world = world(seed, mode);
            world.set_faults(faults);
            let found = run_until_caught_up(&world, seed).await;
            assert_eq!(found, vec![], "{mode:?} seed {seed}");
        }
    }
}

/// While the sink is slow the pipeline does not read the source. That time is not silence
/// of the source: a sink that needs longer for one write than a healthy source may be
/// silent must not make the pipeline start again.
#[tokio::test(start_paused = true)]
async fn a_slow_sink_is_not_taken_for_a_dead_source() {
    for mode in MODES {
        let seed = 3;
        let world = world(seed, mode);
        world.set_faults(Faults {
            // One write in 50 takes up to 25 s; the source's limit is 10 s.
            sink_stalls: 50,
            ..Faults::default()
        });
        let found = run_until_caught_up(&world, seed).await;
        assert_eq!(found, vec![], "{mode:?}");
        let state = world.state();
        assert!(state.max_in_flight >= LIMIT - 2, "the mailbox never filled");
        let opened = state
            .record
            .iter()
            .filter(|r| matches!(r, Record::Opened { .. }))
            .count();
        assert_eq!(opened, 1, "{mode:?}: the pipeline started again");
    }
}

/// The batch limit is a setting. A commit of the sink holds whole source transactions, and
/// it is closed by the first one that brings it to the limit, if nothing closed it before.
#[tokio::test(start_paused = true)]
async fn the_batch_limit_closes_a_commit_at_a_transaction_boundary() {
    for mode in MODES {
        let seed = 3;
        let script = Script::generate(seed, Shape::default());
        let transactions: Vec<usize> = script
            .transactions
            .iter()
            .map(|t| t.events())
            .filter(|events| *events > 0)
            .collect();
        let mut counts = vec![];
        // The middle limit must be below what the slow sink lets pile up (about ten
        // rows with this seed), or it closes nothing and counts as the largest one does.
        for batch_rows in [1, 8, 1000] {
            let world = world(seed, mode);
            // A sink that is slower than the source, so that there is something to batch.
            world.set_faults(Faults {
                sink_stalls: 50,
                ..Faults::default()
            });
            let settings = Settings {
                batch_rows,
                ..Settings::default()
            };
            let found = run_with(&world, settings, seed).await;
            assert_eq!(found, vec![], "{mode:?} {batch_rows}");
            // The events of each commit that stored any, in order.
            let state = world.state();
            let commits: Vec<usize> = state
                .record
                .iter()
                .filter_map(|r| match r {
                    Record::Committed { events, .. } if *events > 0 => Some(*events),
                    _ => None,
                })
                .collect();
            let mut next = transactions.iter();
            for events in &commits {
                let (mut held, mut before) = (0, 0);
                while held < *events {
                    before = held;
                    held += next.next().expect("a commit of more than the script holds");
                }
                assert_eq!(
                    held, *events,
                    "{mode:?} {batch_rows}: a transaction was split"
                );
                assert!(
                    before < batch_rows,
                    "{mode:?} {batch_rows}: a commit of {events} events went on after {before}"
                );
            }
            assert_eq!(next.next(), None, "{mode:?} {batch_rows}");
            counts.push(commits.len());
        }
        // A limit of one row: every source transaction is a commit of its own.
        assert_eq!(counts[0], transactions.len(), "{mode:?}");
        assert!(
            counts[0] > counts[1] && counts[1] > counts[2],
            "{mode:?} {counts:?}"
        );
    }
}

/// The opposite: a source that says nothing at all is given up after its limit, and a
/// sink that does not answer after the limit of a call.
#[tokio::test(start_paused = true)]
async fn a_silent_source_and_a_hanging_sink_are_given_up() {
    for (faults, wanted) in [
        (
            Faults {
                // Rare enough for the largest transaction (2,500 rows) to get through.
                source_silent: 4000,
                ..Faults::default()
            },
            Record::SourceSilent,
        ),
        (
            Faults {
                commit_hangs: 5,
                ..Faults::default()
            },
            Record::SinkHung { commit: true },
        ),
        (
            Faults {
                write_hangs: 4000,
                ..Faults::default()
            },
            Record::SinkHung { commit: false },
        ),
        (
            Faults {
                connect_hangs: 2,
                ..Faults::default()
            },
            Record::ConnectHung,
        ),
    ] {
        for mode in MODES {
            let mut happened = 0;
            for seed in 1..=8 {
                let world = world(seed, mode);
                world.set_faults(faults);
                let found = run_until_caught_up(&world, seed).await;
                assert_eq!(found, vec![], "{mode:?} {wanted:?} seed {seed}");
                happened += usize::from(world.state().record.contains(&wanted));
            }
            assert!(
                happened >= 3,
                "{mode:?}: {wanted:?} in {happened} of 8 runs"
            );
        }
    }
}

/// A sink without a position and no slot: the pipeline asks for the tables, creates the
/// slot, reads every table and then the stream.
#[tokio::test(start_paused = true)]
async fn a_first_start_takes_a_snapshot_of_every_table() {
    for mode in [SinkMode::Transactional, SinkMode::TransactionalLog] {
        for seed in 1..=10 {
            let world = world(seed, mode);
            world.unstarted(None, 3);
            assert_eq!(
                run_until_caught_up(&world, seed).await,
                vec![],
                "{mode:?} {seed}"
            );
            let state = world.state();
            let count = |op: cdc_core::Op| state.store.iter().filter(|e| e.op == op).count();
            let tables = state.script.relations.len();
            assert_eq!(count(cdc_core::Op::SnapshotBegin), tables);
            assert_eq!(count(cdc_core::Op::SnapshotEnd), tables);
            assert_eq!(state.snapshots.len(), tables);
            // Each table once, under one snapshot.
            let taken = |r: &&Record| matches!(r, Record::SnapshotTaken { .. });
            assert_eq!(state.record.iter().filter(taken).count(), 1);
            // The rows come first, and nothing was stored twice.
            let first_change = state.store.iter().position(|e| e.tx.is_some());
            let last_row = state.store.iter().rposition(|e| e.tx.is_none()).unwrap();
            assert!(first_change.is_none_or(|at| at > last_row));
            assert!(count(cdc_core::Op::Read) > 0);
        }
    }
}

/// A table the publication does not name gets no snapshot, and its changes are delivered
/// from where the slot starts.
#[tokio::test(start_paused = true)]
async fn a_table_without_a_snapshot_is_delivered_from_the_slot_on() {
    for seed in 1..=10 {
        let world = world(seed, SinkMode::Transactional);
        let unlisted = world.state().script.relations[seed as usize % 5].oid;
        world.unstarted(Some(unlisted), 1000);
        assert_eq!(run_until_caught_up(&world, seed).await, vec![]);
        let state = world.state();
        assert!(state.snapshots.iter().all(|t| t.table.oid != unlisted));
        let of_table = |e: &&cdc_core::RowEvent| e.relation.oid == unlisted;
        assert!(state.store.iter().filter(of_table).all(|e| e.tx.is_some()));
    }
}

/// A table that is published after the tables were listed and before the slot exists: the
/// stream does not have the rows it held by then, so it must get a snapshot like the others.
#[tokio::test(start_paused = true)]
async fn a_table_published_while_the_slot_is_created_gets_a_snapshot() {
    for seed in 1..=10 {
        let world = world(seed, SinkMode::Transactional);
        let late = world.state().script.relations[seed as usize % 5].oid;
        world.unstarted(Some(late), 1000);
        world.publish_late();
        assert_eq!(run_until_caught_up(&world, seed).await, vec![]);
        let state = world.state();
        assert_eq!(state.snapshots.len(), state.script.relations.len());
        let done =
            |t: &cdc_core::TableProgress| matches!(t.progress, cdc_core::Progress::Done { .. });
        assert!(state.snapshots.iter().all(done), "seed {seed}");
        let begun =
            |e: &&cdc_core::RowEvent| e.relation.oid == late && e.op == cdc_core::Op::SnapshotBegin;
        assert_eq!(state.store.iter().filter(begun).count(), 1, "seed {seed}");
    }
}

/// `SnapshotMode::Never`: the slot is created and nothing is read. Any sink can do that.
#[tokio::test(start_paused = true)]
async fn a_first_start_without_a_snapshot_creates_the_slot() {
    for mode in MODES {
        for seed in 1..=5 {
            let world = world(seed, mode);
            world.unstarted(None, 3);
            let settings = Settings {
                snapshot: cdc_engine::SnapshotMode::Never,
                ..Settings::default()
            };
            assert_eq!(
                run_with(&world, settings, seed).await,
                vec![],
                "{mode:?} {seed}"
            );
            let state = world.state();
            assert!(state.slot && state.snapshots.is_empty());
            assert!(state.store.iter().all(|e| e.tx.is_some()));
            assert!(state.store.iter().all(|e| e.position >= state.slot_origin));
        }
    }
}

/// A sink that cannot store events and the record of snapshots together refuses, and the
/// pipeline ends: it does not go on to a stream that would leave the rows out.
#[tokio::test(start_paused = true)]
async fn a_sink_that_cannot_take_a_snapshot_ends_the_run() {
    let world = world(3, SinkMode::Append);
    world.unstarted(None, 3);
    let mut connector = FakeConnector::new(world.clone());
    let run = supervisor::run(
        &mut connector,
        Settings::default(),
        false,
        3,
        std::future::pending(),
    );
    let error = format!("{:#}", run.await.unwrap_err());
    assert!(error.contains("cannot store events and the record of snapshots together"));
    let state = world.state();
    assert!(!state.slot && state.store.is_empty());
}
