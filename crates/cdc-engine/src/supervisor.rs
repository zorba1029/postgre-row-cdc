//! Supervisor: starts the Receiver Actor and the Sink Actor, waits for them, and restarts them.
//!
//! Strategy is one-for-all: the two actors share the changes in flight in the channel, so when
//! one stops the other is stopped too and both start again from the sink's checkpoint.
//! A transient error (lost connection) is retried with backoff; anything else ends the run.
use crate::{receiver_actor, receiver_actor::PeerStopped, sink_actor, Settings};
use anyhow::{anyhow, bail, ensure, Result};
use cdc_core::{lsn, Connector, Durable, Lsn, Sink, SinkState, Source, StartState, SLOT};
use std::{future::Future, pin::Pin, time::Duration};
use tokio::{
    sync::{mpsc, watch},
    task::JoinError,
    time::Instant,
};
use tracing::{debug, info, info_span, warn, Instrument};

/// Bounds the memory held between the two actors and is where backpressure starts.
const MAILBOX: usize = 1024;
const BACKOFF_MIN: Duration = Duration::from_secs(1);
const BACKOFF_MAX: Duration = Duration::from_secs(30);
/// A run this long counts as recovered: the next failure starts at the shortest backoff.
const HEALTHY_AFTER: Duration = Duration::from_secs(60);
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);
/// How long a start waits for a slot that another connection is reading. The server needs a
/// moment to notice that the previous process is gone; a slot that is still in use after
/// this belongs to another pipeline.
const SLOT_BUSY_TIMEOUT: Duration = Duration::from_secs(30);
const SLOT_BUSY_POLL: Duration = Duration::from_secs(1);
/// How long reading the start state and opening both ends may take. A server that accepts
/// the connection and then says nothing would otherwise stop the pipeline without an error.
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

async fn bounded<T>(
    what: &str,
    call: impl Future<Output = Result<T, cdc_core::Error>>,
) -> Result<T, cdc_core::Error> {
    match tokio::time::timeout(CONNECT_TIMEOUT, call).await {
        Ok(result) => result,
        Err(_) => Err(cdc_core::Error::transient(format!(
            "{what} took longer than {} s",
            CONNECT_TIMEOUT.as_secs()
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

/// 1 s, 2 s, 4 s ... capped at 30 s, then spread over the upper half so that several
/// pipelines do not reconnect at the same moment.
fn backoff(attempt: u32, random: u64) -> Duration {
    let full = BACKOFF_MIN
        .saturating_mul(1 << attempt.min(5))
        .min(BACKOFF_MAX)
        .as_millis() as u64;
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
struct Stop<'a, F> {
    signal: Pin<&'a mut F>,
    requested: bool,
}

impl<F: Future<Output = ()>> Stop<'_, F> {
    /// Completes when a stop is requested; at once if it already was. Cancel-safe.
    async fn requested(&mut self) {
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

/// Refuses to start when changes may have been lost or would be stored in the wrong place,
/// and returns the position to start from: the one the sink recorded.
/// These errors are not retried: starting again cannot bring the changes back.
fn start_check(state: &StartState) -> Result<Lsn> {
    let Some(slot) = state.slot else {
        bail!("replication slot {SLOT} does not exist; run `cdc setup`");
    };
    let SinkState::Initialised {
        source,
        timeline,
        checkpoint,
    } = &state.sink
    else {
        ensure!(
            !slot.lost,
            "replication slot {SLOT} was invalidated (wal_status=lost) and the sink is not \
             initialised; drop the slot and run `cdc setup`"
        );
        bail!(
            "the sink is not initialised: it holds no record of the source it belongs to. A new \
             sink is initialised by `cdc setup`. If this sink was in use before, it was lost or \
             replaced and the events it held are gone"
        );
    };
    let (checkpoint, durable) = (*checkpoint, lsn(*checkpoint));
    ensure!(
        !slot.lost,
        "replication slot {SLOT} was invalidated (wal_status=lost): the server removed WAL the \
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
    if let Some(confirmed) = slot.confirmed {
        ensure!(
            confirmed <= checkpoint,
            "replication slot {SLOT} is at {}, ahead of the sink checkpoint {durable}: \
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
    Ok(checkpoint)
}

/// Reads the start state, waiting while another connection still reads the slot.
/// `None`: a stop was requested meanwhile.
///
/// `busy_since` is when the slot was first seen in use and outlives this call: a look that
/// fails with a lost connection must not start the wait from the beginning, or a pipeline
/// with an unreliable connection would wait for a taken slot for ever.
async fn inspect_when_free<C: Connector>(
    connector: &mut C,
    busy_since: &mut Option<Instant>,
    stop: &mut Stop<'_, impl Future<Output = ()>>,
) -> Result<Option<StartState>> {
    loop {
        let state = bounded("reading the start state", connector.inspect()).await?;
        let Some(pid) = state.slot.and_then(|slot| slot.active_pid) else {
            *busy_since = None;
            return Ok(Some(state));
        };
        let since = *busy_since.get_or_insert_with(Instant::now);
        ensure!(
            since.elapsed() < SLOT_BUSY_TIMEOUT,
            "replication slot {SLOT} is in use by another connection (server process {pid}) \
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

/// One life of the two actors. `Ok` means a clean stop: `until` was reached or a stop was
/// requested.
async fn pipeline<S: Source, K: Sink>(
    source: S,
    sink: K,
    settings: Settings,
    start: Lsn,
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
        sink_actor::run(sink, settings.batch_rows, changes_rx, durable_tx).in_current_span(),
    );
    let mut receiver = tokio::spawn(
        receiver_actor::run(source, changes_tx, durable_rx, stop_rx, start, until)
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

/// Reads where to start, checks that nothing was lost, opens both ends and runs them.
async fn life<C: Connector>(
    connector: &mut C,
    settings: Settings,
    once: bool,
    restart: bool,
    busy_since: &mut Option<Instant>,
    stop: &mut Stop<'_, impl Future<Output = ()>>,
) -> Result<()> {
    let Some(state) = inspect_when_free(connector, busy_since, stop).await? else {
        return Ok(());
    };
    debug!(?state, "start check");
    let start = start_check(&state)?;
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
            "consumer ready: public.orders"
        ),
        None => info!(mode = %"streaming", start = %lsn(start), "consumer ready: public.orders"),
    }
    let (source, sink) = bounded("opening the source and the sink", connector.open(start)).await?;
    pipeline(source, sink, settings, start, until, stop).await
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
        let result = life(
            connector,
            settings,
            once,
            run > 1,
            &mut busy_since,
            &mut stop,
        )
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
        let wait = backoff(attempt, next_random(&mut random));
        attempt += 1;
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
            },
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
            assert_eq!(start_check(&state(confirmed)).unwrap(), 0x200);
        }
        // The checkpoint may be exactly the end of the WAL: an idle source.
        let mut idle = state(Some(0x200));
        idle.wal_end = 0x200;
        assert_eq!(start_check(&idle).unwrap(), 0x200);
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

    #[test]
    fn backoff_grows_and_is_capped() {
        for (attempt, full_ms) in [(0, 1000), (1, 2000), (4, 16000), (5, 30000), (40, 30000)] {
            for random in [0, 1, 999, u64::MAX] {
                let ms = backoff(attempt, random).as_millis() as u64;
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
