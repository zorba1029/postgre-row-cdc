//! Supervisor: starts the Receiver Actor and the Sink Actor, waits for them, and restarts them.
//!
//! Strategy is one-for-all: the two actors share the changes in flight in the channel, so when
//! one stops the other is stopped too and both start again from the sink's checkpoint.
//! A transient error (lost connection) is retried with backoff; anything else ends the run.
use crate::{receiver_actor, receiver_actor::PeerStopped, sink_actor};
use anyhow::{anyhow, bail, ensure, Result};
use cdc_core::{lsn, Connector, Durable, Lsn, Sink, SlotState, Source, SLOT};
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

/// Refuses to start when changes may have been lost. `checkpoint` is the position the sink
/// recorded, `slot` is `None` if the slot does not exist.
/// These errors are not retried: starting again cannot bring the changes back.
fn start_check(checkpoint: Option<Lsn>, slot: Option<SlotState>) -> Result<()> {
    let durable = lsn(checkpoint.unwrap_or(0));
    let Some(slot) = slot else {
        bail!("replication slot {SLOT} does not exist; run `cdc setup`");
    };
    ensure!(
        !slot.lost,
        "replication slot {SLOT} was invalidated (wal_status=lost): the server removed WAL the \
         slot still needed, so changes after {durable} cannot be received. To recover, drop the \
         slot, run `cdc setup` and reload the table; row_events is incomplete from {durable} on"
    );
    // Without a checkpoint nothing was stored yet and the slot's own position is the start.
    if let (Some(checkpoint), Some(confirmed)) = (checkpoint, slot.confirmed) {
        ensure!(
            confirmed <= checkpoint,
            "replication slot {SLOT} is at {}, ahead of the sink checkpoint {durable}: \
             changes between the two were confirmed without being stored and may be missing",
            lsn(confirmed)
        );
    }
    Ok(())
}

/// One life of the two actors. `Ok` means a clean stop: `until` was reached or a stop was
/// requested.
async fn pipeline<S: Source, K: Sink>(
    source: S,
    sink: K,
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
    let mut sink = tokio::spawn(sink_actor::run(sink, changes_rx, durable_tx).in_current_span());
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
    once: bool,
    stop: &mut Stop<'_, impl Future<Output = ()>>,
) -> Result<()> {
    let state = connector.inspect().await?;
    debug!(
        checkpoint = %lsn(state.checkpoint.unwrap_or(0)),
        slot = ?state.slot,
        "start check"
    );
    start_check(state.checkpoint, state.slot)?;
    let start = state.checkpoint.unwrap_or(0);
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
    let (source, sink) = connector.open(start).await?;
    pipeline(source, sink, start, until, stop).await
}

/// Runs the pipeline until `stop` completes or a fatal error occurs. With `once`, also ends
/// when everything that existed at the start has been stored; an error then ends the run
/// instead of a restart. `seed` spreads the backoff.
pub async fn run<C: Connector>(
    connector: &mut C,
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
    loop {
        run += 1;
        let span = info_span!("stream", run);
        let started = Instant::now();
        let result = life(connector, once, &mut stop)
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

    #[test]
    fn only_classified_errors_are_retried() {
        let lost = anyhow::Error::from(cdc_core::Error::transient("connection lost"));
        assert!(is_transient(&lost.context("receiver stopped")));
        let bad = anyhow::Error::from(cdc_core::Error::fatal("unsupported pgoutput tag 84"));
        assert!(!is_transient(&bad.context("receiver stopped")));
        assert!(!is_transient(&anyhow!("COMMIT without BEGIN")));
        assert!(!is_transient(&anyhow::Error::from(PeerStopped)));
    }

    #[test]
    fn start_check_rules() {
        let slot = |confirmed| {
            Some(SlotState {
                confirmed,
                lost: false,
            })
        };
        assert!(start_check(Some(0x200), slot(Some(0x200))).is_ok());
        assert!(start_check(Some(0x200), slot(Some(0x100))).is_ok());
        assert!(start_check(Some(0x200), slot(None)).is_ok());
        // nothing stored yet: start wherever the slot is
        assert!(start_check(None, slot(Some(0x100))).is_ok());

        let ahead = start_check(Some(0x200), slot(Some(1 << 32))).unwrap_err();
        assert!(ahead
            .to_string()
            .contains("is at 1/0, ahead of the sink checkpoint 0/200"));
        let lost = SlotState {
            confirmed: Some(0x100),
            lost: true,
        };
        let lost = start_check(Some(0x200), Some(lost)).unwrap_err();
        assert!(lost.to_string().contains("invalidated"));
        let missing = start_check(Some(0x200), None).unwrap_err();
        assert!(missing.to_string().contains("cdc setup"));
        for fatal in [ahead, lost, missing] {
            assert!(!is_transient(&fatal));
        }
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
