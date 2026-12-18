//! Supervisor: starts the Receiver and the Sink, waits for them, and restarts them.
//!
//! Strategy is one-for-all: the two actors share the changes in flight in the channel, so when
//! one stops the other is stopped too and both start again from the Sink's checkpoint.
//! A transient error (lost connection) is retried with backoff; anything else ends the process.
use crate::{
    connect, database_url, lock, now_ms, receiver, receiver::PeerStopped, sink, sink::Durable,
    streaming, CrashAt, SLOT,
};
use anyhow::{anyhow, bail, ensure, Result};
use pgwire_replication::{Lsn, PgWireError};
use postgres::Client;
use std::time::{Duration, Instant};
use tokio::{
    sync::{mpsc, watch},
    task::JoinError,
};
use tracing::{debug, info, info_span, warn, Instrument};

/// Bounds the memory held between the two actors and is where backpressure starts.
const MAILBOX: usize = 1024;
const BACKOFF_MIN: Duration = Duration::from_secs(1);
const BACKOFF_MAX: Duration = Duration::from_secs(30);
/// A run this long counts as recovered: the next failure starts at the shortest backoff.
const HEALTHY_AFTER: Duration = Duration::from_secs(60);
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);

/// Connection-level SQLSTATEs: connection exceptions (class 08), server shutting down or
/// starting, too many connections, and a slot still held by the previous connection.
fn transient_state(code: &str) -> bool {
    code.starts_with("08") || matches!(code, "57P01" | "57P02" | "57P03" | "53300" | "55006")
}

/// Whether starting again can help. Decode errors, unsupported tables, permission problems
/// and anything unrecognised are not: they would fail the same way again.
fn is_transient(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        if let Some(e) = cause.downcast_ref::<PgWireError>() {
            return match e {
                PgWireError::Server(text) => text
                    .split_once("SQLSTATE ")
                    .and_then(|(_, rest)| rest.get(..5))
                    .is_some_and(transient_state),
                other => other.is_transient(),
            };
        }
        if let Some(e) = cause.downcast_ref::<tokio_postgres::Error>() {
            return match e.code() {
                Some(state) => transient_state(state.code()),
                None => e.is_closed(),
            };
        }
        cause.downcast_ref::<std::io::Error>().is_some()
    })
}

/// 1 s, 2 s, 4 s ... capped at 30 s, then spread over the upper half so that several
/// consumers do not reconnect at the same moment.
fn backoff(attempt: u32, seed: u64) -> Duration {
    let full = BACKOFF_MIN
        .saturating_mul(1 << attempt.min(5))
        .min(BACKOFF_MAX)
        .as_millis() as u64;
    Duration::from_millis(full / 2 + seed % (full / 2 + 1))
}

/// Ctrl+C or SIGTERM.
async fn stop_requested() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        if let Ok(mut term) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = term.recv() => {}
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}

fn outcome(name: &str, joined: Result<Result<()>, JoinError>) -> Result<()> {
    match joined {
        Ok(result) => result.map_err(|e| e.context(format!("{name} stopped"))),
        Err(e) => Err(anyhow!("{name} task: {e}")),
    }
}

/// Refuses to start when changes may have been lost. `slot` is the slot's
/// `(confirmed_flush_lsn, wal_status)`, `None` if the slot does not exist.
/// These errors are not retried: starting again cannot bring the changes back.
fn start_check(durable: Lsn, slot: Option<(Option<&str>, Option<&str>)>) -> Result<()> {
    let Some((confirmed, status)) = slot else {
        bail!("replication slot {SLOT} does not exist; run `consumer setup`");
    };
    ensure!(
        status != Some("lost"),
        "replication slot {SLOT} was invalidated (wal_status=lost): the server removed WAL the \
         slot still needed, so changes after {durable} cannot be received. To recover, drop the \
         slot, run `consumer setup` and reload the table; row_events is incomplete from {durable} on"
    );
    let confirmed = confirmed.map(Lsn::parse).transpose();
    let confirmed = confirmed.map_err(|e| anyhow!("confirmed_flush_lsn: {e:?}"))?;
    if let Some(confirmed) = confirmed {
        // Without a checkpoint nothing was stored yet and the slot's own position is the start.
        ensure!(
            durable.is_zero() || confirmed <= durable,
            "replication slot {SLOT} is at {confirmed}, ahead of the sink checkpoint {durable}: \
             changes between the two were confirmed without being stored and may be missing"
        );
    }
    Ok(())
}

/// Reads where to start. `db` holds the advisory lock; if it was lost with the connection,
/// both are taken again.
fn prepare(db: &mut Client, once: bool) -> Result<(Lsn, Option<Lsn>)> {
    if db.is_closed() {
        *db = connect()?;
        lock(db)?;
    }
    let start = streaming::durable_lsn(db)?;
    let slot = db.query_opt(
        "SELECT confirmed_flush_lsn::text, wal_status FROM pg_replication_slots WHERE slot_name=$1",
        &[&SLOT],
    )?;
    let slot = slot
        .as_ref()
        .map(|row| (row.get::<_, Option<&str>>(0), row.get::<_, Option<&str>>(1)));
    debug!(checkpoint = %start, slot = ?slot, "start check");
    start_check(start, slot)?;
    let until = if once {
        let now: String = db
            .query_one("SELECT pg_current_wal_lsn()::text", &[])?
            .get(0);
        Some(Lsn::parse(&now).map_err(|e| anyhow!("wal lsn: {e:?}"))?)
    } else {
        None
    };
    Ok((start, until))
}

/// One life of the two actors. `Ok` means a clean stop: `--once` reached its target or a
/// stop was requested.
async fn pipeline(start: Lsn, until: Option<Lsn>, crash_at: Option<CrashAt>) -> Result<()> {
    let config = streaming::replication_config(&database_url(), start)?;
    let (changes_tx, changes_rx) = mpsc::channel(MAILBOX);
    let (durable_tx, durable_rx) = watch::channel(Durable {
        lsn: start.as_u64(),
        with_events: false,
    });
    let (stop_tx, stop_rx) = watch::channel(false);
    // The actors' lines carry the span of this life (`stream{run=N}`).
    let mut sink =
        tokio::spawn(sink::run(database_url(), changes_rx, durable_tx, crash_at).in_current_span());
    let mut receiver = tokio::spawn(
        receiver::run(config, changes_tx, durable_rx, stop_rx, until, crash_at).in_current_span(),
    );
    let (abort_sink, abort_receiver) = (sink.abort_handle(), receiver.abort_handle());

    // A clean stop of one actor is followed by a clean stop of the other; an error of one
    // stops the other at once.
    let both = async {
        tokio::select! {
            joined = &mut receiver => match outcome("receiver", joined) {
                Ok(()) => outcome("sink", sink.await),
                // The Receiver only noticed that the Sink ended: report the Sink's reason.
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
        result = &mut both => result,
        _ = stop_requested() => {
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
    }
}

/// `db` is the SQL connection that holds the advisory lock.
pub fn run(db: &mut Client, once: bool, crash_at: Option<CrashAt>) -> Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let mut attempt = 0;
    let mut life = 0u32;
    loop {
        life += 1;
        let span = info_span!("stream", run = life);
        let started = Instant::now();
        let result = prepare(db, once).and_then(|(start, until)| {
            span.in_scope(|| match until {
                Some(until) => {
                    info!(mode = %"streaming", %start, %until, "consumer ready: public.orders")
                }
                None => info!(mode = %"streaming", %start, "consumer ready: public.orders"),
            });
            runtime.block_on(pipeline(start, until, crash_at).instrument(span.clone()))
        });
        let error = match result {
            Ok(()) => {
                span.in_scope(|| info!("consumer stopped"));
                return Ok(());
            }
            Err(e) if once || !is_transient(&e) => return Err(e),
            Err(e) => e,
        };
        if started.elapsed() >= HEALTHY_AFTER {
            attempt = 0;
        }
        let wait = backoff(attempt, now_ms() as u64);
        attempt += 1;
        span.in_scope(|| {
            warn!(
                error = %format_args!("{error:#}"),
                attempt,
                "restarting in {:.1}s",
                wait.as_secs_f32()
            )
        });
        let stopped = runtime.block_on(async {
            tokio::select! {
                _ = tokio::time::sleep(wait) => false,
                _ = stop_requested() => true,
            }
        });
        if stopped {
            return Ok(());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn server(text: &str) -> anyhow::Error {
        anyhow::Error::from(PgWireError::Server(text.into())).context("receiver stopped")
    }

    #[test]
    fn connection_errors_are_retried() {
        let io = std::io::Error::from(std::io::ErrorKind::ConnectionReset);
        assert!(is_transient(&anyhow::Error::from(PgWireError::from(io))));
        assert!(is_transient(&anyhow::Error::from(std::io::Error::from(
            std::io::ErrorKind::ConnectionRefused
        ))));
        assert!(is_transient(&server(
            "terminating connection due to administrator command (SQLSTATE 57P01)"
        )));
        assert!(is_transient(&server(
            "replication slot \"row_lab_slot\" is active for PID 71 (SQLSTATE 55006)"
        )));
    }

    #[test]
    fn other_errors_end_the_process() {
        assert!(!is_transient(&anyhow!("unsupported pgoutput tag 84")));
        assert!(!is_transient(&anyhow::Error::from(PeerStopped)));
        assert!(!is_transient(&server(
            "can no longer get changes from replication slot (SQLSTATE 55000)"
        )));
        assert!(!is_transient(&server("no code at all")));
        assert!(!is_transient(&anyhow::Error::from(PgWireError::Auth(
            "password authentication failed".into()
        ))));
    }

    #[test]
    fn start_check_rules() {
        let at = |s| Lsn::parse(s).unwrap();
        let ok = Some("reserved");
        assert!(start_check(at("0/200"), Some((Some("0/200"), ok))).is_ok());
        assert!(start_check(at("0/200"), Some((Some("0/100"), ok))).is_ok());
        // nothing stored yet: start wherever the slot is
        assert!(start_check(Lsn::ZERO, Some((Some("0/100"), ok))).is_ok());

        let ahead = start_check(at("0/200"), Some((Some("1/0"), ok))).unwrap_err();
        assert!(ahead.to_string().contains("ahead of the sink checkpoint"));
        let lost = start_check(at("0/200"), Some((Some("0/100"), Some("lost")))).unwrap_err();
        assert!(lost.to_string().contains("invalidated"));
        let missing = start_check(at("0/200"), None).unwrap_err();
        assert!(missing.to_string().contains("consumer setup"));
        for fatal in [ahead, lost, missing] {
            assert!(!is_transient(&fatal));
        }
    }

    #[test]
    fn backoff_grows_and_is_capped() {
        for (attempt, full_ms) in [(0, 1000), (1, 2000), (4, 16000), (5, 30000), (40, 30000)] {
            for seed in [0, 1, 999, u64::MAX] {
                let ms = backoff(attempt, seed).as_millis() as u64;
                assert!(
                    (full_ms / 2..=full_ms).contains(&ms),
                    "{attempt} {seed} {ms}"
                );
            }
        }
    }
}
