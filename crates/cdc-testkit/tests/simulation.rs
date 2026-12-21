//! Deterministic simulation: the real pipeline (`cdc-engine`) against the in-memory source and
//! sink, with faults, process crashes and stop requests drawn from a seed. Every run is checked
//! against the invariants; a failing seed repeats the same run.
//!
//! `make sim SEEDS=5000 START=1` runs many seeds; `SIM_SEED=n` runs one and prints its record.
use cdc_engine::{supervisor, Settings};
use cdc_testkit::{
    check, Disaster, FakeConnector, Faults, Plan, Record, Rng, Script, Shape, SinkMode, Violation,
    World,
};
use std::time::Duration;
use tokio::runtime::Builder;

/// The mailbox (1,024) plus the change each actor holds in its hands.
const LIMIT: usize = 1026;
/// Virtual time a life may take before it counts as stuck.
const PATIENCE: Duration = Duration::from_secs(4 * 3600);

/// How one life of the process ended.
#[derive(Debug, PartialEq, Eq)]
enum End {
    /// The server knows that everything is stored.
    CaughtUp,
    Crashed,
    /// A requested stop was carried out.
    Stopped,
    /// The pipeline gave up with an error that a restart cannot fix.
    Fatal(String),
    Stuck,
}

/// Everything a seed decides, besides the script.
struct Scenario {
    mode: SinkMode,
    /// Rows after which the Sink Actor commits at the next transaction boundary.
    batch_rows: usize,
    faults: Faults,
    /// One entry per life that is cut short, then a last life without faults.
    lives: Vec<Plan>,
    /// What strikes from outside, if anything. The pipeline must then refuse to go on.
    disaster: Option<Disaster>,
}

fn scenario(seed: u64, script: &Script) -> Scenario {
    let mut rng = Rng::new(seed ^ 0xA076_1D64_78BD_642F);
    let mode = SinkMode::ALL[rng.below(3) as usize];
    let mut pick = |rates: &[u32]| rates[rng.below(rates.len() as u64) as usize];
    // A transaction must arrive whole on one connection, so a fault per call has to be rare
    // enough for the largest transaction to get through.
    let faults = Faults {
        source_lost: pick(&[0, 20_000, 60_000]),
        report_delayed: pick(&[0, 2, 5]),
        write_fails: pick(&[0, 30_000, 90_000]),
        commit_fails: pick(&[0, 20, 80]),
        commit_unconfirmed: pick(&[0, 20, 80]),
        connect_fails: pick(&[0, 3, 10]),
        max_delay_ms: u64::from(pick(&[0, 5, 40])),
        sink_stalls: pick(&[0, 0, 200, 1000]),
        keepalive_in_transaction: pick(&[0, 5, 50]),
        // Less than the pipeline is willing to wait for (30 s).
        slot_busy: pick(&[0, 3, 20]),
        superseded_unclear: pick(&[0, 1, 3]),
        write_hangs: pick(&[0, 30_000, 90_000]),
        commit_hangs: pick(&[0, 20, 80]),
        source_silent: pick(&[0, 20_000, 60_000]),
        open_unconfirmed: pick(&[0, 3, 10]),
        connect_hangs: pick(&[0, 5, 20]),
    };
    // About as many calls as one pass over the script takes.
    let calls = 3 * script.rows() as u64 + 6 * script.transactions.len() as u64 + 20;
    let disaster = rng
        .one_in(5)
        .then(|| Disaster::ALL[rng.below(Disaster::ALL.len() as u64) as usize]);
    let mut lives = vec![];
    for _ in 0..rng.below(6) {
        let at = Some(rng.between(1, calls));
        lives.push(match rng.below(6) {
            0 | 1 => Plan {
                stop_at: at,
                ..Plan::default()
            },
            // Another pipeline takes the sink over while this one is running.
            2 => Plan {
                rival_at: at,
                ..Plan::default()
            },
            _ => Plan {
                crash_at: at,
                ..Plan::default()
            },
        });
    }
    if let Some(disaster) = disaster {
        lives.push(Plan {
            disaster_at: Some((rng.between(1, calls), disaster)),
            ..Plan::default()
        });
    }
    // From a commit per source transaction to more rows than the mailbox holds.
    let batch_rows = [1, 3, 50, 1000, 4000][rng.below(5) as usize];
    Scenario {
        mode,
        batch_rows,
        faults,
        lives,
        disaster,
    }
}

/// One life of the process, in its own runtime with a paused clock. Dropping the runtime
/// drops the actors where they stand, as a killed process would.
fn life(world: &World, settings: Settings, plan: Plan, seed: u64) -> End {
    live(world, settings, plan, seed, true)
}

/// As `life`. With `finish` unset the run is not stopped when it has caught up, so only a
/// stop request, a crash or the pipeline itself ends it.
fn live(world: &World, settings: Settings, plan: Plan, seed: u64, finish: bool) -> End {
    world.arm(plan);
    let runtime = Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .expect("runtime");
    runtime.block_on(async {
        let stop = async {
            tokio::select! {
                biased;
                _ = world.stop_requested() => {}
                _ = async {
                    while !(finish && world.caught_up()) {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                } => {}
            }
        };
        let mut connector = FakeConnector::new(world.clone());
        tokio::select! {
            biased;
            _ = world.crashed() => End::Crashed,
            result = supervisor::run(&mut connector, settings, false, seed, stop) => match result {
                Err(e) => End::Fatal(format!("{e:#}")),
                Ok(()) if world.caught_up() => End::CaughtUp,
                Ok(()) => End::Stopped,
            },
            _ = tokio::time::sleep(PATIENCE) => End::Stuck,
        }
    })
}

/// Runs one seed to the end.
fn simulate(seed: u64) -> Result<World, String> {
    let (world, result) = run(seed);
    result.map(|()| world)
}

/// Runs one seed to the end and also returns the world, whatever the result.
fn run(seed: u64) -> (World, Result<(), String>) {
    run_as(seed, None)
}

/// As `run`. With `careless`, the sink is one that stores a repeated event again and does
/// not do what such a sink must do when it opens.
fn run_as(seed: u64, careless: Option<()>) -> (World, Result<(), String>) {
    let mut shape_rng = Rng::new(seed ^ 0x51AF_D7ED_558C_CD27);
    let shape = Shape {
        transactions: shape_rng.between(1, 60) as usize,
        rows: shape_rng.between(0, 8),
        big_one_in: 15,
        big_rows: 1500,
    };
    let script = Script::generate(seed, shape);
    let mut scenario = scenario(seed, &script);
    if careless.is_some() {
        scenario.mode = SinkMode::TransactionalLog;
        // What makes the rule necessary: a commit the pipeline gave up is stored after the
        // pipeline has read where to start.
        scenario.faults.commit_hangs = 20;
    }
    let world = World::new(script, scenario.mode, seed);
    if careless.is_some() {
        world.set_careless();
    }
    world.set_faults(scenario.faults);
    let result = play(&world, &scenario, seed).map_err(|what| {
        format!(
            "seed {seed} ({:?}, batch of {} rows, {:?}): {what}",
            scenario.mode, scenario.batch_rows, scenario.faults
        )
    });
    (world, result)
}

fn play(world: &World, scenario: &Scenario, seed: u64) -> Result<(), String> {
    let fail = |what: String| Err(what);
    let settings = Settings {
        batch_rows: scenario.batch_rows,
    };

    for (n, plan) in scenario.lives.iter().enumerate() {
        let end = life(world, settings, *plan, seed.wrapping_add(n as u64));
        let struck = world.state().struck;
        match end {
            End::CaughtUp | End::Crashed | End::Stopped => {}
            // Taken over by another pipeline: this one must end, and the next life is the
            // newest sink again.
            End::Fatal(e) if plan.rival_at.is_some() && e.contains("superseded") => {}
            End::Fatal(e) if struck.is_some_and(|d| e.contains(d.refusal())) => break,
            End::Fatal(e) => return fail(format!("life {n} failed: {e}")),
            End::Stuck => return fail(format!("life {n} made no progress")),
        }
    }

    let mut violations = if let Some(disaster) = scenario.disaster {
        // It happens at the latest now, if the life it was planned for ended before.
        world.strike(disaster);
        // The pipeline must refuse to go on, and what it stored must still be right.
        match live(world, settings, Plan::default(), seed, false) {
            End::Fatal(e) if e.contains(disaster.refusal()) => {}
            other => return fail(format!("ran on after {disaster:?}: {other:?}")),
        }
        let mut found = check(world, LIMIT);
        found.retain(|v| !matches!(v, Violation::Missing { .. } | Violation::Stalled { .. }));
        found
    } else {
        // No more faults: the pipeline has to finish the script.
        world.set_faults(Faults::default());
        match life(world, settings, Plan::default(), seed) {
            End::CaughtUp => {}
            other => return fail(format!("did not catch up: {other:?}")),
        }
        check(world, LIMIT)
    };
    if violations.is_empty() {
        return Ok(());
    }
    violations.truncate(5);
    fail(format!("{violations:?}"))
}

fn env(name: &str) -> Option<u64> {
    std::env::var(name).ok()?.parse().ok()
}

/// What happened in a run, without the bulk of every single confirmation.
#[test]
fn slow_sinks_fill_the_mailbox() {
    // Without this the backpressure path of the Receiver Actor would not be exercised.
    let full = (1..=300)
        .filter(|seed| simulate(*seed).is_ok_and(|w| w.state().max_in_flight >= LIMIT - 2))
        .count();
    assert!(
        full >= 5,
        "the mailbox filled up in only {full} of 300 seeds"
    );
}

fn summary(world: &World) -> String {
    let state = world.state();
    let count = |wanted: fn(&Record) -> bool| state.record.iter().filter(|r| wanted(r)).count();
    format!(
        "{:?}: {} transactions, {} rows, {} stored; {} opens, {} crashes, {} stops, \
         {} lost connections, {} failed commits",
        state.mode,
        state.script.transactions.len(),
        state.script.rows(),
        state.store.len(),
        count(|r| matches!(r, Record::Opened { .. })),
        count(|r| matches!(r, Record::Crashed { .. })),
        count(|r| matches!(r, Record::StopRequested { .. })),
        count(|r| matches!(r, Record::SourceLost)),
        count(|r| matches!(r, Record::CommitFailed { .. })),
    )
}

#[test]
fn seeds_hold_the_invariants() {
    if let Some(seed) = env("SIM_SEED") {
        let (world, result) = run(seed);
        println!("seed {seed}: {}", summary(&world));
        if let Err(e) = result {
            let state = world.state();
            let from = state
                .record
                .len()
                .saturating_sub(env("SIM_TAIL").unwrap_or(40) as usize);
            for record in &state.record[from..] {
                println!("  {record:?}");
            }
            println!(
                "  confirmed {:X}, checkpoint {:X}, durable {:X}, last end {:X}, wal end {:X}",
                state.confirmed,
                state.checkpoint,
                state.durable,
                state.script.last_end(),
                state.script.wal_end
            );
            panic!("{e}");
        }
        return;
    }
    let start = env("SIM_START").unwrap_or(1);
    let seeds = env("SIM_SEEDS").unwrap_or(200);
    let workers = std::thread::available_parallelism().map_or(4, |n| n.get() as u64);
    let mut failures = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..workers)
            .map(|worker| {
                scope.spawn(move || {
                    (start..start + seeds)
                        .filter(|seed| seed % workers == worker)
                        .filter_map(|seed| simulate(seed).err())
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        handles
            .into_iter()
            .flat_map(|h| h.join().expect("worker"))
            .collect::<Vec<_>>()
    });
    failures.sort();
    println!(
        "simulation: seeds {start}..{} run, {} failed",
        start + seeds,
        failures.len()
    );
    for failure in failures.iter().take(10) {
        println!("  {failure}");
    }
    assert!(failures.is_empty(), "rerun one with SIM_SEED=<seed>");
}

/// The rule for a sink that cannot drop a repeated event (`Connector::open`): the checker
/// must notice a sink that does not follow it. Without this test the seeds above would
/// pass just as well if the rule were never needed.
#[test]
fn a_sink_that_does_not_compare_its_position_is_caught() {
    let caught = (1..=300)
        .filter(|seed| {
            run_as(*seed, Some(()))
                .1
                .is_err_and(|e| e.contains("Twice"))
        })
        .count();
    println!("careless sink: an event stored twice in {caught} of 300 seeds");
    assert!(
        caught >= 3,
        "an event was stored twice in only {caught} of 300 seeds"
    );
}

#[test]
fn a_seed_repeats_exactly() {
    let mut eventful = 0;
    for seed in 1..=30 {
        let first = simulate(seed).unwrap_or_else(|e| panic!("{e}"));
        let second = simulate(seed).unwrap_or_else(|e| panic!("{e}"));
        let (a, b) = (first.state(), second.state());
        assert!(
            a.record == b.record,
            "seed {seed}: the records of two runs differ"
        );
        assert!(
            a.store == b.store,
            "seed {seed}: the stores of two runs differ"
        );
        if a.record
            .iter()
            .any(|r| matches!(r, Record::Crashed { .. } | Record::SourceLost))
        {
            eventful += 1;
        }
    }
    assert!(
        eventful >= 10,
        "only {eventful} of 30 runs had a crash or a lost connection"
    );
}

#[test]
fn scenarios_cover_every_sink_and_every_disruption() {
    let (mut modes, mut crashes, mut stops, mut rivals) = (vec![], 0, 0, 0);
    let mut batches = vec![];
    let mut disasters = vec![];
    for seed in 1..=200 {
        let script = Script::generate(seed, Shape::default());
        let scenario = scenario(seed, &script);
        modes.push(scenario.mode);
        batches.push(scenario.batch_rows);
        crashes += scenario
            .lives
            .iter()
            .filter(|p| p.crash_at.is_some())
            .count();
        stops += scenario
            .lives
            .iter()
            .filter(|p| p.stop_at.is_some())
            .count();
        rivals += scenario
            .lives
            .iter()
            .filter(|p| p.rival_at.is_some())
            .count();
        disasters.extend(scenario.disaster);
    }
    assert!(SinkMode::ALL.iter().all(|mode| modes.contains(mode)));
    assert!(batches.contains(&1) && batches.contains(&1000) && batches.contains(&4000));
    assert!(
        crashes > 100 && stops > 50 && rivals > 30,
        "{crashes} {stops} {rivals}"
    );
    for disaster in Disaster::ALL {
        assert!(disasters.contains(&disaster), "{disaster:?} never happens");
    }
}
