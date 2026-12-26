//! Deterministic simulation: the real pipeline (`cdc-engine`) against the in-memory source and
//! sink, with faults, process crashes and stop requests drawn from a seed. Every run is checked
//! against the invariants; a failing seed repeats the same run.
//!
//! `make sim SEEDS=5000 START=1` runs many seeds; `SIM_SEED=n` runs one and prints its record.
use cdc_core::{Lsn, RowEvent};
use cdc_engine::{supervisor, Settings, SnapshotMode};
use cdc_testkit::{
    check, Disaster, FakeConnector, Faults, Mark, Plan, Record, Rng, Script, Shape, SinkMode,
    Violation, World,
};
use std::{sync::Arc, time::Duration};
use tokio::runtime::Builder;

/// The mailbox (1,024) plus the change each actor holds in its hands.
const LIMIT: usize = 1026;
/// Virtual time a life may take before it counts as stuck. A first start under the densest
/// faults takes long without being stuck: a snapshot is some hundred commits of the sink,
/// one in ten of them fails, and a start needs three connections of which half fail or
/// hang, each followed by a wait of up to 30 s. Of 20,000 seeds 8 did not end in 4 h and
/// all ended in 40 h (notes/dev-log-v0.7.md, Step 2).
///
/// `SIM_PATIENCE_HOURS`: to tell a seed that is slow from one that never ends.
fn patience() -> Duration {
    let hours = std::env::var("SIM_PATIENCE_HOURS")
        .ok()
        .and_then(|h| h.parse().ok())
        .unwrap_or(96);
    Duration::from_secs(hours * 3600)
}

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
    first: First,
}

/// What the pipeline finds when it starts for the first time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum First {
    /// As after `cdc setup`: the slot, and the sink at its position.
    Ready,
    /// No slot and a sink without a position. The pipeline creates the slot,
    SlotOnly,
    /// and before that asks for a snapshot of every table the publication names, which
    /// leaves out `unlisted`. Tables are read in chunks of `chunk_rows` rows.
    Snapshot {
        unlisted: Option<u32>,
        chunk_rows: usize,
    },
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
        // Drawn below, from a sequence of its own.
        snapshot_lost: 0,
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

    // What the first start finds has a sequence of its own, so that the rest of a seed's
    // scenario is what it was before there were snapshots. A log cannot take a snapshot
    // (`cdc_core::Sink::advance`), and a disaster is refused by a sink that was in use.
    let mut rng = Rng::new(seed ^ 0x3C6E_F372_FE94_F82B);
    let first = match rng.below(4) {
        _ if disaster.is_some() => First::Ready,
        0 | 1 if mode.atomic() => First::Snapshot {
            unlisted: rng.one_in(3).then(|| {
                let tables = &script.relations;
                tables[rng.below(tables.len() as u64) as usize].oid
            }),
            chunk_rows: [1, 3, 8, 1000][rng.below(4) as usize],
        },
        2 => First::SlotOnly,
        _ => First::Ready,
    };
    let mut faults = faults;
    if first != First::Ready {
        faults.snapshot_lost = [0, 2, 4][rng.below(3) as usize];
        // The part before the stream is a few dozen calls of the thousands a pass takes:
        // lives that are cut short there, before the others.
        let mut early = vec![];
        for _ in 0..rng.below(4) {
            let at = Some(rng.between(1, 70));
            early.push(match rng.below(6) {
                0 | 1 => Plan {
                    stop_at: at,
                    ..Plan::default()
                },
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
        early.append(&mut lives);
        lives = early;
    }
    // `cdc snapshot` while the sink is in use: a sequence of its own again. It opens the
    // sink as another pipeline does, and asks for a snapshot of some tables.
    let mut rng = Rng::new(seed ^ 0x9E37_79B9_7F4A_7C15);
    if mode.atomic() && disaster.is_none() {
        let tables = script.relations.len().min(60) as u32;
        let some = |rng: &mut Rng| rng.between(1, (1u64 << tables) - 1);
        for plan in lives.iter_mut().filter(|plan| plan.rival_at.is_some()) {
            if rng.one_in(2) {
                plan.rival_requests = some(&mut rng);
            }
        }
        for _ in 0..rng.below(3) {
            let at = lives.len() - rng.below(lives.len() as u64 + 1) as usize;
            let asked = Plan {
                rival_at: Some(rng.between(1, calls)),
                rival_requests: some(&mut rng),
                ..Plan::default()
            };
            lives.insert(at, asked);
        }
    }
    // A pipeline that loses its source about when another pipeline takes its sink: a
    // sequence of its own again. It must end by itself (notes/failover-report.md 6.3). A
    // process that had not opened the sink then is nobody's predecessor and goes on trying:
    // the stop is for that one. It comes late: a pipeline that is superseded in the middle
    // of a large transaction first stores what its mailbox holds, and learns at the commit.
    let mut rng = Rng::new(seed ^ 0xD1B5_4A32_D192_ED03);
    if disaster.is_none() && rng.one_in(4) {
        let rival = rng.between(1, calls);
        let cut = (rival + rng.below(30)).saturating_sub(rng.below(30)).max(1);
        let at = lives.len() - rng.below(lives.len() as u64 + 1) as usize;
        let lost = Plan {
            rival_at: Some(rival),
            cut_at: Some(cut),
            stop_at: Some(rival.max(cut) + 3000),
            ..Plan::default()
        };
        lives.insert(at, lost);
    }
    Scenario {
        mode,
        batch_rows,
        faults,
        lives,
        disaster,
        first,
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
            result = supervisor::run_metered(&mut connector, settings, Arc::new(world.clone()), false, seed, stop) => match result {
                Err(e) => End::Fatal(format!("{e:#}")),
                Ok(()) if world.caught_up() => End::CaughtUp,
                Ok(()) => End::Stopped,
            },
            _ = tokio::time::sleep(patience()) => End::Stuck,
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
        // Often: with one in twenty the seeds that reach it were four of 300, and one
        // after the order of the random numbers changed.
        scenario.faults.commit_hangs = 4;
        scenario.first = First::Ready;
    }
    let world = World::new(script, scenario.mode, seed);
    match scenario.first {
        First::Ready => {}
        First::SlotOnly => world.unstarted(None, 1),
        First::Snapshot {
            unlisted,
            chunk_rows,
        } => world.unstarted(unlisted, chunk_rows),
    }
    if careless.is_some() {
        world.set_careless();
    }
    world.set_faults(scenario.faults);
    let result = play(&world, &scenario, seed).map_err(|what| {
        format!(
            "seed {seed} ({:?}, {:?}, batch of {} rows, {:?}): {what}",
            scenario.mode, scenario.first, scenario.batch_rows, scenario.faults
        )
    });
    (world, result)
}

fn play(world: &World, scenario: &Scenario, seed: u64) -> Result<(), String> {
    let fail = |what: String| Err(what);
    let settings = Settings {
        batch_rows: scenario.batch_rows,
        snapshot: match scenario.first {
            First::SlotOnly => SnapshotMode::Never,
            First::Ready | First::Snapshot { .. } => SnapshotMode::Initial,
        },
        // A server that does not answer is given up sooner than the five minutes a real
        // one gets: a table of a thousand chunks is read in many runs here, and each of
        // them may meet one.
        snapshot_start: Duration::from_secs(20),
        ..Settings::default()
    };

    for (n, plan) in scenario.lives.iter().enumerate() {
        let end = life(world, settings, *plan, seed.wrapping_add(n as u64));
        let struck = world.state().struck;
        if plan.cut_at.is_some()
            && world.state().cut_and_superseded()
            && !matches!(&end, End::Fatal(e) if e.contains("superseded"))
            && !matches!(end, End::CaughtUp)
        {
            return fail(format!(
                "life {n}: a superseded pipeline that could not reach its source did not \
                 end as superseded: {end:?}"
            ));
        }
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
         {} lost connections, {} failed commits, {} snapshots",
        state.mode,
        state.script.transactions.len(),
        state.script.rows(),
        state.store.len(),
        count(|r| matches!(r, Record::Opened { .. })),
        count(|r| matches!(r, Record::Crashed { .. })),
        count(|r| matches!(r, Record::StopRequested { .. })),
        count(|r| matches!(r, Record::SourceLost)),
        count(|r| matches!(r, Record::CommitFailed { .. })),
        count(|r| matches!(r, Record::SnapshotTaken { .. })),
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
        caught >= 10,
        "an event was stored twice in only {caught} of 300 seeds"
    );
}

/// `cdc snapshot` in the seeds: without this test they could all pass with no table ever
/// asked for again.
#[test]
fn snapshots_are_asked_for_again() {
    let (mut asked, mut twice, mut kept, mut cut, mut same, mut during) = (0, 0, 0, 0, 0, 0);
    let mut withdrawn = 0;
    for seed in 1..=400 {
        let world = simulate(seed).unwrap_or_else(|e| panic!("{e}"));
        let state = world.state();
        let requests = |r: &&Record| matches!(r, Record::SnapshotRequested { .. });
        let requests = state.record.iter().filter(requests).count();
        if requests == 0 {
            continue;
        }
        asked += 1;
        twice += usize::from(requests > 1);
        let events = state.script.events();
        let (mut before, mut between, mut again, mut open) = (false, false, false, false);
        let mut gone = false;
        for (oid, marks) in &state.marks {
            let of_table = || events.iter().filter(|e| e.relation.oid == *oid);
            for pair in marks.windows(2) {
                match (pair[0], pair[1]) {
                    // A table that had a snapshot or a stream, asked for and read again:
                    (Mark::Requested(at), Mark::Done(from)) if at > 0 => {
                        // changes of it the sink held already, and changes that are in
                        // the rows of the new snapshot only.
                        let held = |e: &&RowEvent| (state.slot_origin..at).contains(&e.position);
                        before |= of_table().any(|e| held(&e));
                        between |= of_table().any(|e| (at..from).contains(&e.position));
                    }
                    // Asked for while it was asked for or being read.
                    (Mark::Requested(_), Mark::Requested(at)) => open |= at > 0,
                    _ => {}
                }
            }
            // The new snapshot at the position of the one before.
            let done = |m: &Mark| match m {
                Mark::Done(from) => Some(*from),
                Mark::Requested(_) | Mark::Withdrawn => None,
            };
            let done: Vec<Lsn> = marks.iter().filter_map(done).collect();
            again |= done.windows(2).any(|pair| pair[0] == pair[1]);
            gone |= marks.contains(&Mark::Withdrawn);
        }
        withdrawn += usize::from(gone);
        kept += usize::from(before);
        cut += usize::from(between);
        same += usize::from(again);
        during += usize::from(open);
    }
    println!(
        "asked for again: in {asked} of 400 seeds, more than once in {twice}; changes the sink \
         held already in {kept}, changes only in the new rows in {cut}; a snapshot at the \
         position of the one before in {same}; asked for while not done in {during}; \
         withdrawn for a table the publication does not have in {withdrawn}"
    );
    assert!(asked >= 60 && twice >= 15 && kept >= 30 && cut >= 30);
    assert!(same >= 3 && during >= 5);
}

/// What the seeds do to the part before the stream. Without this test they could all pass
/// with snapshots that were never cut short.
#[test]
fn snapshots_are_cut_short_and_taken_up_again() {
    let (mut taken, mut again, mut held, mut lost, mut crashed) = (0, 0, 0, 0, 0);
    let (mut slots, mut untold, mut at_commit, mut left_out, mut unlisted) = (0, 0, 0, 0, 0);
    for seed in 1..=400 {
        let world = simulate(seed).unwrap_or_else(|e| panic!("{e}"));
        let state = world.state();
        let count = |wanted: fn(&Record) -> bool| state.record.iter().filter(|r| wanted(r)).count();
        let snapshots = count(|r| matches!(r, Record::SnapshotTaken { held: false, .. }));
        slots += count(|r| matches!(r, Record::SlotCreated { .. })).min(1);
        untold += count(|r| matches!(r, Record::SlotCreated { told: false, .. })).min(1);
        if snapshots == 0 {
            continue;
        }
        taken += 1;
        again += usize::from(snapshots > 1);
        held += count(|r| matches!(r, Record::SnapshotTaken { held: true, .. })).min(1);
        lost += count(|r| matches!(r, Record::SnapshotLost)).min(1);
        // The process died before the first table was done.
        let done = |r: &Record| matches!(r, Record::Opened { .. });
        let stream = state.record.iter().position(done).unwrap_or(usize::MAX);
        let died = |r: &Record| matches!(r, Record::Crashed { .. });
        crashed += usize::from(
            state
                .record
                .iter()
                .position(died)
                .is_some_and(|at| at < stream),
        );
        // A snapshot made exactly where a transaction commits that changed the table, and
        // one that showed changes the slot still sends.
        let from = |oid: u32| {
            let table = state.snapshots.iter().find(|t| t.table.oid == oid)?;
            match table.progress {
                cdc_core::Progress::Done { from, .. } => Some(from),
                _ => None,
            }
        };
        let events = state.script.events();
        let stream = events.iter().filter(|e| e.position >= state.slot_origin);
        let (mut exact, mut before, mut free) = (false, false, false);
        for event in stream {
            match from(event.relation.oid) {
                Some(from) => {
                    exact |= event.position == from;
                    before |= event.position < from;
                }
                None => free = true,
            }
        }
        at_commit += usize::from(exact);
        left_out += usize::from(before);
        unlisted += usize::from(free);
    }
    println!(
        "snapshots: {taken} of 400 seeds; taken again in {again}, read on in {held}, lost in \
         {lost}, process died in {crashed}; a commit at the snapshot's position in {at_commit}, \
         changes left out in {left_out}, a table without a snapshot in {unlisted}; slot created \
         in {slots}, without the answer in {untold}"
    );
    assert!(taken >= 80 && again >= 40 && held >= 30 && lost >= 15 && crashed >= 30);
    assert!(at_commit >= 8 && left_out >= 50 && unlisted >= 10);
    assert!(slots >= 150 && untold >= 10);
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
            a.measured == b.measured,
            "seed {seed}: what the pipeline measured differs between two runs"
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
    let (mut modes, mut crashes, mut stops, mut rivals, mut cuts) = (vec![], 0, 0, 0, 0);
    let mut batches = vec![];
    let mut disasters = vec![];
    let (mut snapshots, mut slots) = (0, 0);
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
        cuts += scenario.lives.iter().filter(|p| p.cut_at.is_some()).count();
        disasters.extend(scenario.disaster);
        match scenario.first {
            First::Ready => {}
            First::SlotOnly => slots += 1,
            First::Snapshot { .. } => snapshots += 1,
        }
    }
    assert!(snapshots > 40 && slots > 25, "{snapshots} {slots}");
    assert!(SinkMode::ALL.iter().all(|mode| modes.contains(mode)));
    assert!(batches.contains(&1) && batches.contains(&1000) && batches.contains(&4000));
    assert!(
        crashes > 100 && stops > 50 && rivals > 30 && cuts > 30,
        "{crashes} {stops} {rivals} {cuts}"
    );
    for disaster in Disaster::ALL {
        assert!(disasters.contains(&disaster), "{disaster:?} never happens");
    }
}
