//! The real pipeline (`cdc-engine`) against the in-memory source and sink.
use cdc_engine::supervisor;
use cdc_testkit::{
    check, FakeConnector, Faults, Record, Script, Shape, SinkMode, Violation, World,
};
use std::time::Duration;

/// The mailbox (1,024) plus the change each actor holds in its hands.
const LIMIT: usize = 1026;
const MODES: [SinkMode; 2] = [SinkMode::Transactional, SinkMode::Append];

fn world(seed: u64, mode: SinkMode) -> World {
    World::new(Script::generate(seed, Shape::default()), mode, seed)
}

/// Runs until the server knows that everything is stored, then asks for a stop.
/// Virtual time: an hour passes in an instant when nothing else is left to do.
async fn run_until_caught_up(world: &World, seed: u64) -> Vec<Violation> {
    let caught_up = async {
        while !world.caught_up() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    let mut connector = FakeConnector::new(world.clone());
    let run = supervisor::run(&mut connector, false, seed, caught_up);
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
            supervisor::run(&mut connector, true, seed, std::future::pending())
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
