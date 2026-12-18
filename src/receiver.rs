//! Receiver Actor: owns the replication connection, the relation cache and the receive position.
//!
//! Mailbox: `Durable` from the Sink (watch). Sends: `Change` on the bounded channel.
//! The only position it ever reports to the server is the Sink's durable position.
use crate::{
    event,
    pgoutput::{Change, Decoder},
    sink::Durable,
    CrashAt,
};
use anyhow::{bail, Result};
use pgwire_replication::{
    FeedbackObserver, Lsn, ReplicationClient, ReplicationConfig, ReplicationEvent,
};
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use tokio::sync::{mpsc, watch};
use tracing::{debug, trace, warn};

/// Upper bound on how long a durable position waits before the server is told.
const STATUS_INTERVAL: Duration = Duration::from_secs(1);
const FINAL_FEEDBACK_TIMEOUT: Duration = Duration::from_secs(10);
/// An idle marker costs the Sink one transaction, so they are spaced out.
const IDLE_INTERVAL: Duration = Duration::from_secs(10);
/// Events the client library holds in front of the Sink's mailbox.
const CLIENT_BUFFER: usize = 1024;

/// The Sink ended first; its own result says why.
#[derive(Debug)]
pub struct PeerStopped;

impl std::fmt::Display for PeerStopped {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("sink stopped")
    }
}

impl std::error::Error for PeerStopped {}

/// Whether a keepalive at `wal_end` should become an idle marker. Only outside a transaction
/// and only when the server is past everything already forwarded: then every transaction
/// that committed before `wal_end` is already in the channel, ahead of the marker.
fn idle_due(in_txn: bool, wal_end: u64, position: u64, since_last: Option<Duration>) -> bool {
    !in_txn && wal_end > position && since_last.is_none_or(|d| d >= IDLE_INTERVAL)
}

struct Receiver {
    client: ReplicationClient,
    decoder: Decoder,
    changes: mpsc::Sender<Change>,
    durable: watch::Receiver<Durable>,
    /// Set once a position that covers stored row events was handed to the client.
    events_acked: Arc<AtomicBool>,
    stop: watch::Receiver<bool>,
    /// End of the last transaction or idle marker forwarded to the Sink.
    position: u64,
    last_idle: Option<Instant>,
}

impl Receiver {
    fn report(&mut self) {
        let durable = *self.durable.borrow_and_update();
        if durable.with_events {
            self.events_acked.store(true, Ordering::Relaxed);
        }
        trace!(durable = %Lsn(durable.lsn), with_events = durable.with_events, "position handed to the client");
        self.client.update_applied_lsn(Lsn(durable.lsn));
    }

    /// Waits for room in the Sink's mailbox. Durable positions keep flowing to the server
    /// meanwhile; the client library keeps the connection alive while nothing is read.
    /// Returns `false` if a stop was requested first; the change is then dropped and the
    /// Sink rolls back the transaction it belongs to.
    async fn send(&mut self, change: Change) -> Result<bool> {
        // A permit borrows the sender; a clone keeps `self` free for `report`.
        let changes = self.changes.clone();
        loop {
            tokio::select! {
                permit = changes.reserve() => {
                    permit.map_err(|_| PeerStopped)?.send(change);
                    return Ok(true);
                }
                changed = self.durable.changed() => {
                    changed.map_err(|_| PeerStopped)?;
                    self.report();
                }
                _ = self.stop.changed() => return Ok(false),
            }
        }
    }

    fn idle(&mut self, wal_end: u64) -> Option<Change> {
        let since_last = self.last_idle.map(|t| t.elapsed());
        if !idle_due(
            self.decoder.in_transaction(),
            wal_end,
            self.position,
            since_last,
        ) {
            return None;
        }
        self.position = wal_end;
        self.last_idle = Some(Instant::now());
        debug!(wal_end = %Lsn(wal_end), "idle marker");
        Some(Change::Idle { wal_end })
    }

    fn decode(&mut self, received: ReplicationEvent) -> Result<Option<Change>> {
        Ok(match received {
            ReplicationEvent::Begin { xid, final_lsn, .. } => {
                Some(self.decoder.begin(xid, final_lsn.as_u64())?)
            }
            ReplicationEvent::Commit { lsn, end_lsn, .. } => {
                self.position = end_lsn.as_u64();
                Some(self.decoder.commit(lsn.as_u64(), end_lsn.as_u64())?)
            }
            ReplicationEvent::XLogData { data, .. } => {
                let change = self.decoder.decode(&data)?;
                if let Some(Change::Row { relation, .. }) = &change {
                    event::ensure_supported(relation)?;
                }
                change
            }
            ReplicationEvent::Message { prefix, .. } => {
                bail!("unexpected logical message {prefix}")
            }
            ReplicationEvent::KeepAlive { .. } | ReplicationEvent::StoppedAt { .. } => None,
        })
    }
}

/// Runs until `stop` is signalled, the stream ends or, with `until`, until the server reports
/// that it has sent everything up to that position. Then closes the Sink's mailbox, waits for the Sink to
/// finish, reports its final position and closes the connection.
pub async fn run(
    mut config: ReplicationConfig,
    changes: mpsc::Sender<Change>,
    durable: watch::Receiver<Durable>,
    stop: watch::Receiver<bool>,
    until: Option<Lsn>,
    crash_at: Option<CrashAt>,
) -> Result<()> {
    let events_acked = Arc::new(AtomicBool::new(false));
    let position = config.start_lsn.as_u64();
    config = config
        .with_status_interval(STATUS_INTERVAL)
        .with_buffer_size(CLIENT_BUFFER);
    if crash_at == Some(CrashAt::AfterFeedback) {
        let acked = events_acked.clone();
        // Called after a status update that advanced the reported position was written.
        config = config.with_feedback_observer(FeedbackObserver::new(move |_| {
            if acked.load(Ordering::Relaxed) {
                warn!(point = ?CrashAt::AfterFeedback, "crash injected; exiting with code 86");
                std::process::exit(86)
            }
        }));
    }
    let mut client = ReplicationClient::connect(config).await?;
    client.wait_started().await?;
    debug!(start = %Lsn(position), "replication started");
    let mut me = Receiver {
        client,
        decoder: Decoder::default(),
        changes,
        durable,
        events_acked,
        stop,
        position,
        last_idle: None,
    };

    loop {
        tokio::select! {
            received = me.client.recv() => {
                let Some(received) = received? else {
                    debug!("stream ended by the server");
                    break;
                };
                trace!(?received, "received");
                let keepalive = match &received {
                    ReplicationEvent::KeepAlive { wal_end, .. } => Some(wal_end.as_u64()),
                    _ => None,
                };
                let change = match keepalive {
                    Some(wal_end) => me.idle(wal_end),
                    None => me.decode(received)?,
                };
                if let Some(change) = change {
                    if !me.send(change).await? {
                        break;
                    }
                }
                if let (Some(until), Some(wal_end)) = (until, keepalive) {
                    if wal_end >= until.as_u64() && !me.decoder.in_transaction() {
                        debug!(wal_end = %Lsn(wal_end), %until, "target reached");
                        break;
                    }
                }
            }
            changed = me.durable.changed() => {
                changed.map_err(|_| PeerStopped)?;
                me.report();
            }
            _ = me.stop.changed() => {
                debug!("stop requested");
                break;
            }
        }
    }

    // Closing the mailbox lets the Sink store what it has and stop.
    let Receiver {
        mut client,
        changes,
        mut durable,
        events_acked,
        ..
    } = me;
    drop(changes);
    while durable.changed().await.is_ok() {}
    let last = *durable.borrow();
    if last.with_events {
        events_acked.store(true, Ordering::Relaxed);
    }
    client.update_applied_lsn(Lsn(last.lsn));
    let metrics = client.metrics();
    let reported = async {
        while metrics.last_applied_lsn() < Lsn(last.lsn) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    // Not fatal: the next start resumes from the Sink's checkpoint either way.
    if tokio::time::timeout(FINAL_FEEDBACK_TIMEOUT, reported)
        .await
        .is_err()
    {
        warn!(durable = %Lsn(last.lsn), "final position was not reported to the server in time");
    } else {
        debug!(durable = %Lsn(last.lsn), "final position reported");
    }
    client.shutdown().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn idle_marker_rules() {
        let long_ago = Some(IDLE_INTERVAL);
        assert!(idle_due(false, 200, 100, None));
        assert!(idle_due(false, 200, 100, long_ago));
        // inside a transaction, nothing new on the server, or too soon after the last marker
        assert!(!idle_due(true, 200, 100, None));
        assert!(!idle_due(false, 100, 100, None));
        assert!(!idle_due(false, 200, 100, Some(Duration::from_secs(9))));
    }
}
