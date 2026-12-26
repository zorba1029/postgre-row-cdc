//! Supervisor: starts the Receiver Actor and the Sink Actor, waits for them, and restarts them.
//!
//! Strategy is one-for-all: the two actors share the changes in flight in the channel, so when
//! one stops the other is stopped too and both start again from the sink's checkpoint.
//! A transient error (lost connection) is retried with backoff; anything else ends the run.
use crate::{receiver_actor, receiver_actor::PeerStopped, sink_actor, snapshot, Env, Settings};
use anyhow::{anyhow, bail, ensure, Context, Result};
use cdc_core::{
    lsn, slot, Connector, Durable, Lsn, Measured, Meter, NoMeter, Phase, Progress, Sink, SinkState,
    Source, StartState,
};
use std::{collections::HashMap, future::Future, pin::Pin, sync::Arc, time::Duration};
use tokio::{
    sync::{mpsc, watch},
    task::JoinError,
    time::Instant,
};
use tracing::{debug, info, info_span, warn, Instrument};

/// Bounds the memory held between the two actors and is where backpressure starts.
const MAILBOX: usize = 1024;
/// A run this long counts as recovered: the next failure starts at the shortest backoff.
const HEALTHY_AFTER: Duration = Duration::from_secs(60);
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);
/// How long a start waits for a slot that another connection is reading. The server needs a
/// moment to notice that the previous process is gone; a slot that is still in use after
/// this belongs to another pipeline.
const SLOT_BUSY_TIMEOUT: Duration = Duration::from_secs(30);
const SLOT_BUSY_POLL: Duration = Duration::from_secs(1);

/// Reading the start state or opening an end, given up after `limit` (`Settings::connect`).
async fn bounded<T>(
    limit: Duration,
    what: &str,
    call: impl Future<Output = Result<T, cdc_core::Error>>,
) -> Result<T, cdc_core::Error> {
    match tokio::time::timeout(limit, call).await {
        Ok(result) => result,
        Err(_) => Err(cdc_core::Error::transient(format!(
            "{what} took longer than {} s",
            limit.as_secs()
        ))),
    }
}

/// Whether starting again can help: the source or the sink said so about one of the causes.
/// Errors of the pipeline itself (a broken sequence of changes) are never retried.
fn is_transient(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        cause
            .downcast_ref::<cdc_core::Error>()
            .is_some_and(cdc_core::Error::is_transient)
    })
}

/// With the settings as they come: 1 s, 2 s, 4 s ... capped at 30 s, then spread over the
/// upper half so that several pipelines do not reconnect at the same moment.
fn backoff(settings: &Settings, attempt: u32, random: u64) -> Duration {
    let full = settings
        .backoff_min
        .saturating_mul(1 << attempt.min(16))
        .min(settings.backoff_max.max(settings.backoff_min))
        .as_millis()
        .max(1) as u64;
    Duration::from_millis(full / 2 + random % (full / 2 + 1))
}

/// SplitMix64: the next value of a sequence that depends on the seed only.
fn next_random(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// The stop signal, remembered once it has been given: a life that fails while it is
/// shutting down must not be started again.
pub(crate) struct Stop<'a, F> {
    signal: Pin<&'a mut F>,
    requested: bool,
}

impl<F: Future<Output = ()>> Stop<'_, F> {
    /// Completes when a stop is requested; at once if it already was. Cancel-safe.
    pub(crate) async fn requested(&mut self) {
        if !self.requested {
            self.signal.as_mut().await;
            self.requested = true;
        }
    }
}

fn outcome(name: &str, joined: Result<Result<()>, JoinError>) -> Result<()> {
    match joined {
        Ok(result) => result.map_err(|e| e.context(format!("{name} stopped"))),
        Err(e) => Err(anyhow!("{name} task: {e}")),
    }
}

/// What a run does first.
#[derive(Debug, PartialEq, Eq)]
enum Start {
    /// The slot has to be created, or tables have to be read (notes/v0.7-spec.md 3.4).
    Prepare(snapshot::Task),
    /// The stream, from the position the sink recorded.
    Stream {
        start: Lsn,
        /// For each table whose snapshot is done, the position it was made at.
        from: HashMap<u32, Lsn>,
    },
}

/// Refuses to start when changes may have been lost or would be stored in the wrong place,
/// and says what the run starts with. These errors are not retried: starting again cannot
/// bring the changes back.
fn start_check(state: &StartState) -> Result<Start> {
    let slot_name = slot();
    let missing = || anyhow!("replication slot {slot_name} does not exist; run `cdc setup`");
    let SinkState::Initialised {
        source,
        timeline,
        checkpoint,
        snapshots,
    } = &state.sink
    else {
        let slot = state.slot.ok_or_else(missing)?;
        ensure!(
            !slot.lost,
            "replication slot {slot_name} was invalidated (wal_status=lost) and the sink is not \
             initialised; drop the slot and run `cdc setup`"
        );
        bail!(
            "the sink is not initialised: it holds no record of the source it belongs to. A new \
             sink is initialised by `cdc setup`. If this sink was in use before, it was lost or \
             replaced and the events it held are gone"
        );
    };
    let (checkpoint, durable) = (*checkpoint, lsn(*checkpoint));
    // Nothing in the sink says that a stream was ever read into it: no position, and no
    // table that is past the request for a snapshot.
    let unused = checkpoint == 0 && snapshots.iter().all(|t| t.progress == Progress::PENDING);
    // A sink that was in use had a slot: that one is gone, and the changes it held back
    // with it.
    ensure!(state.slot.is_some() || unused, missing());
    ensure!(
        !state.slot.is_some_and(|slot| slot.lost),
        "replication slot {slot_name} was invalidated (wal_status=lost): the server removed WAL the \
         slot still needed, so changes after {durable} cannot be received. To recover, drop the \
         slot, initialise the sink again with `cdc setup` and reload the table; the stored \
         events are incomplete from {durable} on"
    );
    ensure!(
        *source == state.source,
        "the sink belongs to a different source: it was set up for {source}, this source is {}. \
         Storing these changes would mix two sources",
        state.source
    );
    ensure!(
        *timeline == state.timeline,
        "the source is on timeline {}, the sink was set up on timeline {timeline}: the source \
         was promoted or restored to a point in time, and the sink checkpoint {durable} does \
         not name a position of the new timeline",
        state.timeline
    );
    let Some(slot) = state.slot else {
        return Ok(Start::Prepare(snapshot::Task {
            create_slot: true,
            record: None,
        }));
    };
    if checkpoint == 0 {
        // A run created the slot and ended before the sink had its position.
        ensure!(
            unused,
            "the sink has no checkpoint, but it records snapshots that were begun: {snapshots:?}"
        );
        let at = slot.confirmed.with_context(|| {
            format!("the sink has no checkpoint and replication slot {slot_name} has no position")
        })?;
        return Ok(Start::Prepare(snapshot::Task {
            create_slot: false,
            record: Some(at),
        }));
    }
    if let Some(confirmed) = slot.confirmed {
        ensure!(
            confirmed <= checkpoint,
            "replication slot {slot_name} is at {}, ahead of the sink checkpoint {durable}: \
             changes between the two were confirmed without being stored and may be missing",
            lsn(confirmed)
        );
    }
    ensure!(
        checkpoint <= state.wal_end,
        "the sink checkpoint {durable} is beyond the end of the source's WAL {}: the source \
         was taken back to an earlier state, and changes it makes before reaching {durable} \
         again would be skipped",
        lsn(state.wal_end)
    );
    let mut from = HashMap::new();
    for table in snapshots {
        match table.progress {
            Progress::Done { from: at, .. } => drop(from.insert(table.table.oid, at)),
            // The stream waits until every table that was asked for is read.
            Progress::Pending { .. } | Progress::Copying { .. } => {
                return Ok(Start::Prepare(snapshot::Task::default()))
            }
            // As a table without a record.
            Progress::Withdrawn { .. } => {}
        }
    }
    Ok(Start::Stream {
        start: checkpoint,
        from,
    })
}

/// Reads the start state, waiting while another connection still reads the slot.
/// `None`: a stop was requested meanwhile.
///
/// `busy_since` is when the slot was first seen in use and outlives this call: a look that
/// fails with a lost connection must not start the wait from the beginning, or a pipeline
/// with an unreliable connection would wait for a taken slot for ever.
async fn inspect_when_free<C: Connector>(
    connector: &mut C,
    limit: Duration,
    busy_since: &mut Option<Instant>,
    stop: &mut Stop<'_, impl Future<Output = ()>>,
) -> Result<Option<StartState>> {
    let slot_name = slot();
    loop {
        let state = bounded(limit, "reading the start state", connector.inspect()).await?;
        let Some(pid) = state.slot.and_then(|slot| slot.active_pid) else {
            *busy_since = None;
            return Ok(Some(state));
        };
        let since = *busy_since.get_or_insert_with(Instant::now);
        ensure!(
            since.elapsed() < SLOT_BUSY_TIMEOUT,
            "replication slot {slot_name} is in use by another connection (server process {pid}) \
             after {} s: another pipeline is running on this slot",
            SLOT_BUSY_TIMEOUT.as_secs()
        );
        debug!(pid, "the slot is still in use; waiting");
        tokio::select! {
            biased;
            _ = stop.requested() => return Ok(None),
            _ = tokio::time::sleep(SLOT_BUSY_POLL) => {}
        }
    }
}

/// The record of snapshots a sink holds.
fn recorded(sink: &SinkState) -> &[cdc_core::TableProgress] {
    match sink {
        SinkState::Uninitialised => &[],
        SinkState::Initialised { snapshots, .. } => snapshots,
    }
}

/// One life of the two actors. `Ok` means a clean stop: `until` was reached or a stop was
/// requested.
async fn pipeline<S: Source, K: Sink>(
    source: S,
    sink: K,
    env: Env,
    start: Lsn,
    from: HashMap<u32, Lsn>,
    until: Option<Lsn>,
    stop: &mut Stop<'_, impl Future<Output = ()>>,
) -> Result<()> {
    let (changes_tx, changes_rx) = mpsc::channel(MAILBOX);
    let (durable_tx, durable_rx) = watch::channel(Durable {
        lsn: start,
        with_events: false,
    });
    let (stop_tx, stop_rx) = watch::channel(false);
    // The actors' lines carry the span of this life (`stream{run=N}`).
    let mut sink = tokio::spawn(
        sink_actor::run(sink, env.clone(), from, changes_rx, durable_tx).in_current_span(),
    );
    let mut receiver = tokio::spawn(
        receiver_actor::run(source, env, changes_tx, durable_rx, stop_rx, start, until)
            .in_current_span(),
    );
    let (abort_sink, abort_receiver) = (sink.abort_handle(), receiver.abort_handle());

    // A clean stop of one actor is followed by a clean stop of the other; an error of one
    // stops the other at once.
    let both = async {
        tokio::select! {
            biased;
            joined = &mut receiver => match outcome("receiver", joined) {
                Ok(()) => outcome("sink", sink.await),
                // The Receiver Actor only noticed that the Sink Actor ended: report its reason.
                Err(e) if e.downcast_ref::<PeerStopped>().is_some() => {
                    outcome("sink", sink.await).and(Err(e))
                }
                Err(e) => {
                    sink.abort();
                    Err(e)
                }
            },
            joined = &mut sink => match outcome("sink", joined) {
                Ok(()) => outcome("receiver", receiver.await),
                Err(e) => {
                    receiver.abort();
                    Err(e)
                }
            },
        }
    };
    tokio::pin!(both);

    tokio::select! {
        biased;
        _ = stop.requested() => {
            info!("stop requested; storing what was received");
            let _ = stop_tx.send(true);
            match tokio::time::timeout(SHUTDOWN_TIMEOUT, &mut both).await {
                Ok(result) => result,
                Err(_) => {
                    // What was not stored is received again on the next start.
                    warn!(timeout_s = SHUTDOWN_TIMEOUT.as_secs(), "did not stop in time; aborting");
                    abort_sink.abort();
                    abort_receiver.abort();
                    Ok(())
                }
            }
        }
        result = &mut both => result,
    }
}

/// Reads where to start, checks that nothing was lost, opens both ends and runs them. When
/// the slot or a snapshot is missing, that comes first, and then the same again.
async fn life<C: Connector>(
    connector: &mut C,
    env: &Env,
    once: bool,
    restart: bool,
    busy_since: &mut Option<Instant>,
    stop: &mut Stop<'_, impl Future<Output = ()>>,
) -> Result<()> {
    let mut prepared = false;
    let limit = env.settings.connect;
    loop {
        env.meter.record(Measured::Phase(Phase::Starting));
        let Some(state) = inspect_when_free(connector, limit, busy_since, stop).await? else {
            return Ok(());
        };
        debug!(?state, "start check");
        env.meter.record(Measured::WalEnd(state.wal_end));
        let (start, from) = match start_check(&state)? {
            Start::Stream { start, from } => (start, from),
            Start::Prepare(_) if prepared => {
                // What was read before the sink was opened was older than what the sink
                // held then, or the record was changed since. The next look is later.
                let moved = "the sink still asks for a snapshot after one was taken";
                return Err(cdc_core::Error::transient(moved).into());
            }
            Start::Prepare(task) => {
                info!(mode = %"snapshot", ?task, "before the stream");
                env.meter.record(Measured::Phase(Phase::Snapshot));
                let began = env.begin();
                let opened = bounded(
                    limit,
                    "opening the snapshot and the sink",
                    connector.open_snapshot(),
                );
                let opened = opened.await?;
                env.end(cdc_core::Stage::Prepare, began);
                snapshot::run(opened, task, env.clone(), stop).await?;
                if stop.requested {
                    return Ok(());
                }
                prepared = true;
                continue;
            }
        };
        if restart {
            // Restarts are repeated for as long as it takes, so someone has to see what the
            // wait costs the source: the WAL its slot holds back.
            let behind = state.wal_end.saturating_sub(start);
            warn!(
                checkpoint = %lsn(start),
                wal_end = %lsn(state.wal_end),
                behind_bytes = behind,
                "starting again; the source keeps the WAL after the checkpoint"
            );
        }
        let until = once.then_some(state.wal_end);
        match until {
            Some(until) => info!(
                mode = %"streaming",
                start = %lsn(start),
                until = %lsn(until),
                "consumer ready"
            ),
            None => {
                info!(mode = %"streaming", start = %lsn(start), "consumer ready")
            }
        }
        let opened = bounded(
            limit,
            "opening the source and the sink",
            connector.open(start),
        );
        let (source, sink) = opened.await?;
        // The record of snapshots was read before the sink was opened, and a table may
        // have been asked for in between (`cdc snapshot`): its changes would be delivered
        // now, and its rows read later. From here on nobody else can change the record.
        let again = bounded(limit, "reading the start state again", connector.inspect());
        let now = again.await?;
        if recorded(&now.sink) != recorded(&state.sink) {
            let changed = "the record of snapshots changed before the sink was opened";
            return Err(cdc_core::Error::transient(changed).into());
        }
        env.meter.record(Measured::Phase(Phase::Streaming));
        return pipeline(source, sink, env.clone(), start, from, until, stop).await;
    }
}

/// Runs the pipeline until `stop` completes or a fatal error occurs. With `once`, also ends
/// when everything that existed at the start has been stored; an error then ends the run
/// instead of a restart. `seed` spreads the backoff.
pub async fn run<C: Connector>(
    connector: &mut C,
    settings: Settings,
    once: bool,
    seed: u64,
    stop: impl Future<Output = ()>,
) -> Result<()> {
    run_metered(connector, settings, Arc::new(NoMeter), once, seed, stop).await
}

/// [`run`], with someone who is told what the pipeline does (notes/v0.8-spec.md 3.2).
pub async fn run_metered<C: Connector>(
    connector: &mut C,
    settings: Settings,
    meter: Arc<dyn Meter>,
    once: bool,
    seed: u64,
    stop: impl Future<Output = ()>,
) -> Result<()> {
    let env = Env { settings, meter };
    tokio::pin!(stop);
    let mut stop = Stop {
        signal: stop,
        requested: false,
    };
    let mut random = seed;
    let mut attempt = 0;
    let mut run = 0u32;
    let mut busy_since = None;
    loop {
        run += 1;
        let span = info_span!("stream", run);
        let started = Instant::now();
        let result = life(connector, &env, once, run > 1, &mut busy_since, &mut stop)
            .instrument(span.clone())
            .await;
        let error = match result {
            Ok(()) => {
                span.in_scope(|| info!("consumer stopped"));
                return Ok(());
            }
            Err(e) if once || !is_transient(&e) => return Err(e),
            Err(e) if stop.requested => {
                // What was not stored is received again on the next start.
                span.in_scope(|| {
                    warn!(error = %format_args!("{e:#}"), "stopped before the shutdown was complete")
                });
                return Ok(());
            }
            Err(e) => e,
        };
        if started.elapsed() >= HEALTHY_AFTER {
            attempt = 0;
        }
        let wait = backoff(&settings, attempt, next_random(&mut random));
        attempt += 1;
        env.meter.record(Measured::Restart { attempt });
        env.meter.record(Measured::Phase(Phase::Waiting));
        span.in_scope(|| {
            warn!(
                error = %format_args!("{error:#}"),
                attempt,
                "restarting in {:.1}s",
                wait.as_secs_f32()
            )
        });
        tokio::select! {
            biased;
            _ = stop.requested() => return Ok(()),
            _ = tokio::time::sleep(wait) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cdc_core::{SlotState, SourceId};

    #[test]
    fn only_classified_errors_are_retried() {
        let lost = anyhow::Error::from(cdc_core::Error::transient("connection lost"));
        assert!(is_transient(&lost.context("receiver stopped")));
        let bad = anyhow::Error::from(cdc_core::Error::fatal("unsupported pgoutput tag 84"));
        assert!(!is_transient(&bad.context("receiver stopped")));
        assert!(!is_transient(&anyhow!("COMMIT without BEGIN")));
        assert!(!is_transient(&anyhow::Error::from(PeerStopped)));
    }

    /// A source at WAL position 0x900 with its slot at `confirmed`, and a sink that was set
    /// up for it with the checkpoint 0x200.
    fn state(confirmed: Option<Lsn>) -> StartState {
        let source = SourceId::new("7000", "row_lab");
        StartState {
            source: source.clone(),
            timeline: 1,
            slot: Some(SlotState {
                confirmed,
                lost: false,
                active_pid: None,
            }),
            wal_end: 0x900,
            sink: SinkState::Initialised {
                source,
                timeline: 1,
                checkpoint: 0x200,
                snapshots: vec![],
            },
        }
    }

    fn stream(start: Lsn) -> Start {
        Start::Stream {
            start,
            from: HashMap::new(),
        }
    }

    fn refused(state: StartState) -> String {
        let error = start_check(&state).unwrap_err();
        assert!(!is_transient(&error));
        error.to_string()
    }

    #[test]
    fn a_run_starts_at_the_sink_checkpoint() {
        for confirmed in [Some(0x200), Some(0x100), None] {
            assert_eq!(start_check(&state(confirmed)).unwrap(), stream(0x200));
        }
        // The checkpoint may be exactly the end of the WAL: an idle source.
        let mut idle = state(Some(0x200));
        idle.wal_end = 0x200;
        assert_eq!(start_check(&idle).unwrap(), stream(0x200));
    }

    #[test]
    fn start_check_refuses_a_slot_that_lost_changes() {
        let ahead = refused(state(Some(1 << 32)));
        assert!(ahead.contains("is at 1/0, ahead of the sink checkpoint 0/200"));

        let mut lost = state(Some(0x100));
        lost.slot.as_mut().unwrap().lost = true;
        assert!(refused(lost).contains("invalidated"));

        let mut missing = state(Some(0x100));
        missing.slot = None;
        assert!(refused(missing).contains("cdc setup"));
    }

    #[test]
    fn start_check_refuses_a_sink_that_does_not_match_the_source() {
        let mut new = state(Some(0x200));
        new.sink = SinkState::Uninitialised;
        assert!(refused(new).contains("the sink is not initialised"));

        let mut other = state(Some(0x200));
        other.source = SourceId::new("7001", "row_lab");
        assert!(refused(other).contains("set up for 7000/row_lab, this source is 7001/row_lab"));
        // Another database of the same server is another source.
        let mut other = state(Some(0x200));
        other.source = SourceId::new("7000", "shop");
        assert!(refused(other).contains("a different source"));

        let mut promoted = state(Some(0x200));
        promoted.timeline = 2;
        assert!(refused(promoted).contains("is on timeline 2, the sink was set up on timeline 1"));

        // The slot went back with the server, so it is not ahead; the WAL end gives it away.
        let mut rewound = state(Some(0x100));
        rewound.wal_end = 0x180;
        assert!(refused(rewound)
            .contains("the sink checkpoint 0/200 is beyond the end of the source's WAL 0/180"));
    }

    /// The sink of `state` with this position and this record of snapshots.
    fn with(mut state: StartState, position: Lsn, tables: &[(u32, Progress)]) -> StartState {
        let SinkState::Initialised {
            checkpoint,
            snapshots,
            ..
        } = &mut state.sink
        else {
            unreachable!()
        };
        *checkpoint = position;
        *snapshots = tables
            .iter()
            .map(|(oid, progress)| cdc_core::TableProgress {
                table: cdc_core::TableId {
                    oid: *oid,
                    schema: "public".into(),
                    name: format!("t{oid}"),
                },
                progress: progress.clone(),
            })
            .collect();
        state
    }

    fn done(from: Lsn) -> Progress {
        Progress::Done {
            from,
            next_index: cdc_core::SNAPSHOT_INDEX + 2,
        }
    }

    fn copying(at: Lsn) -> Progress {
        Progress::Copying {
            at,
            chunks: cdc_core::Chunks::default(),
            next_index: cdc_core::SNAPSHOT_INDEX + 1,
        }
    }

    #[test]
    fn a_sink_that_was_never_used_gets_its_slot() {
        let create = Start::Prepare(snapshot::Task {
            create_slot: true,
            record: None,
        });
        let mut new = with(state(None), 0, &[]);
        new.slot = None;
        assert_eq!(start_check(&new).unwrap(), create);
        // A run asked for the tables and ended before the slot existed.
        let mut asked = with(state(None), 0, &[(1, Progress::PENDING)]);
        asked.slot = None;
        assert_eq!(start_check(&asked).unwrap(), create);
        // A run created the slot and ended before the sink had its position.
        let created = with(state(Some(0x300)), 0, &[(1, Progress::PENDING)]);
        let record = Start::Prepare(snapshot::Task {
            create_slot: false,
            record: Some(0x300),
        });
        assert_eq!(start_check(&created).unwrap(), record);
        assert!(refused(with(state(None), 0, &[])).contains("has no position"));

        // A sink that was in use: its slot is gone.
        for tables in [&[][..], &[(1, copying(0x300))], &[(1, done(0x300))]] {
            let position = if tables.is_empty() { 0x200 } else { 0 };
            let mut used = with(state(None), position, tables);
            used.slot = None;
            assert!(refused(used).contains("does not exist"), "{tables:?}");
        }
        assert!(refused(with(state(Some(0x300)), 0, &[(1, done(0x300))]))
            .contains("no checkpoint, but it records snapshots"));
        // Another source is refused before anything is created.
        let mut other = with(state(None), 0, &[]);
        other.slot = None;
        other.source = SourceId::new("7001", "row_lab");
        assert!(refused(other).contains("a different source"));
    }

    #[test]
    fn snapshots_come_before_the_stream() {
        let prepare = Start::Prepare(snapshot::Task::default());
        let tables = [(1, done(0x180)), (2, Progress::PENDING)];
        assert_eq!(
            start_check(&with(state(Some(0x200)), 0x200, &tables)).unwrap(),
            prepare
        );
        let tables = [(1, done(0x180)), (2, copying(0x400))];
        assert_eq!(
            start_check(&with(state(Some(0x200)), 0x200, &tables)).unwrap(),
            prepare
        );
        // Every table is read: the stream, which leaves out what the snapshots showed.
        let tables = [(1, done(0x180)), (2, done(0x400))];
        let found = start_check(&with(state(Some(0x200)), 0x200, &tables)).unwrap();
        let from = HashMap::from([(1, 0x180), (2, 0x400)]);
        assert_eq!(found, Start::Stream { start: 0x200, from });
        // The other checks still come first.
        let ahead = with(state(Some(0x900)), 0x200, &[(2, Progress::PENDING)]);
        assert!(refused(ahead).contains("ahead of the sink checkpoint"));
    }

    #[test]
    fn backoff_grows_and_is_capped() {
        for (attempt, full_ms) in [(0, 1000), (1, 2000), (4, 16000), (5, 30000), (40, 30000)] {
            for random in [0, 1, 999, u64::MAX] {
                let ms = backoff(&Settings::default(), attempt, random).as_millis() as u64;
                assert!(
                    (full_ms / 2..=full_ms).contains(&ms),
                    "{attempt} {random} {ms}"
                );
            }
        }
    }

    #[test]
    fn the_random_sequence_depends_on_the_seed_only() {
        let sequence = |seed| {
            let mut state = seed;
            [next_random(&mut state), next_random(&mut state)]
        };
        assert_eq!(sequence(7), sequence(7));
        assert_ne!(sequence(7), sequence(8));
        assert_ne!(sequence(7)[0], sequence(7)[1]);
    }
}
