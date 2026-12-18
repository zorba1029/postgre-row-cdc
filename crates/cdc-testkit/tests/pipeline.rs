//! The real pipeline (`cdc-engine`) against the in-memory source and sink.
use cdc_engine::supervisor;
use cdc_testkit::{check, FakeConnector, Faults, Script, Shape, SinkMode, Violation, World};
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

// The pipeline's `select!` picks among ready branches at random. Step 5 fixes the order
// (notes/v0.3-spec.md 3.4) and enables this test.
#[tokio::test(start_paused = true)]
#[ignore = "needs the determinism rules of step 5"]
async fn a_seed_repeats_exactly() {
    let faults = Faults {
        source_lost: 20_000,
        report_delayed: 3,
        commit_fails: 30,
        max_delay_ms: 30,
        ..Faults::default()
    };
    let mut records = vec![];
    for _ in 0..2 {
        let world = world(7, SinkMode::Append);
        world.set_faults(faults);
        run_until_caught_up(&world, 7).await;
        let state = world.state();
        records.push((state.record.clone(), state.store.clone()));
    }
    assert!(
        records[0].0.len() > 50,
        "the run was too quiet to prove anything"
    );
    assert!(records[0] == records[1], "two runs of one seed differ");
}
