//! Receiver Actor: owns the source, the receive position and the idle-marker rule.
//!
//! Mailbox: `Durable` from the Sink Actor (watch) and the stop signal. Sends: `Change` on the
//! bounded channel. The only position it ever reports to the source is the sink's durable one.
use crate::Env;
use anyhow::Result;
use cdc_core::{lsn, Change, Durable, Error, Lsn, Measured, Source, SourceEvent};
use std::time::Duration;
use tokio::{
    sync::{mpsc, watch},
    time::Instant,
};
use tracing::debug;

/// How long closing the source may take: it reports the last position and says goodbye,
/// and a source that does not answer must not keep the pipeline from starting again.
pub const SOURCE_CLOSE_TIMEOUT: Duration = Duration::from_secs(15);

/// The Sink Actor ended first; its own result says why.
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
fn idle_due(
    in_txn: bool,
    wal_end: Lsn,
    position: Lsn,
    since_last: Option<Duration>,
    interval: Duration,
) -> bool {
    !in_txn && wal_end > position && since_last.is_none_or(|d| d >= interval)
}

struct ReceiverActor<S> {
    source: S,
    changes: mpsc::Sender<Change>,
    durable: watch::Receiver<Durable>,
    stop: watch::Receiver<bool>,
    /// End of the last transaction or idle marker forwarded to the Sink Actor.
    position: Lsn,
    /// A `Begin` was forwarded and its `Commit` has not arrived yet.
    in_transaction: bool,
    last_idle: Option<Instant>,
    /// When the transaction being received committed on the source.
    commit_time: i64,
    env: Env,
}

impl<S: Source> ReceiverActor<S> {
    fn report(&mut self) {
        let durable = *self.durable.borrow_and_update();
        self.source.report(durable);
    }

    /// Waits for room in the Sink Actor's mailbox. Durable positions keep flowing to the
    /// source meanwhile. Returns `false` if a stop was requested first; the change is then
    /// dropped and the Sink Actor discards the transaction it belongs to.
    async fn send(&mut self, change: Change) -> Result<bool> {
        // A permit borrows the sender; a clone keeps `self` free for `report`.
        let changes = self.changes.clone();
        let began = Instant::now();
        loop {
            // Fixed order (see lib.rs): a stop and a durable position are never starved by
            // a mailbox that always has room.
            tokio::select! {
                biased;
                _ = self.stop.changed() => return Ok(false),
                changed = self.durable.changed() => {
                    changed.map_err(|_| PeerStopped)?;
                    self.report();
                }
                permit = changes.reserve() => {
                    permit.map_err(|_| PeerStopped)?.send(change);
                    let waited = began.elapsed();
                    if !waited.is_zero() {
                        self.env.meter.record(Measured::Waited(waited));
                    }
                    return Ok(true);
                }
            }
        }
    }

    fn idle(&mut self, wal_end: Lsn) -> Option<Change> {
        let since_last = self.last_idle.map(|t| t.elapsed());
        let interval = self.env.settings.idle_interval;
        if !idle_due(
            self.in_transaction,
            wal_end,
            self.position,
            since_last,
            interval,
        ) {
            return None;
        }
        self.position = wal_end;
        self.last_idle = Some(Instant::now());
        debug!(wal_end = %lsn(wal_end), "idle marker");
        Some(Change::Idle { wal_end })
    }

    fn track(&mut self, change: &Change) {
        match change {
            Change::Begin { commit_time, .. } => {
                self.in_transaction = true;
                self.commit_time = *commit_time;
            }
            Change::Commit { end_lsn, .. } => {
                self.in_transaction = false;
                self.position = *end_lsn;
                let commit_time = self.commit_time;
                self.env.meter.record(Measured::Transaction { commit_time });
                self.env.meter.record(Measured::WalEnd(*end_lsn));
            }
            Change::Row { .. } => self.env.meter.record(Measured::Row),
            Change::Truncate { relations, .. } => {
                for _ in relations {
                    self.env.meter.record(Measured::Row);
                }
            }
            Change::Idle { .. } => {}
        }
    }
}

/// Runs until `stop` is signalled, the stream ends or, with `until`, until the server reports
/// that it has sent everything up to that position. Then closes the Sink Actor's mailbox,
/// waits for it to finish, and closes the source with the last durable position.
pub(crate) async fn run<S: Source>(
    source: S,
    env: Env,
    changes: mpsc::Sender<Change>,
    durable: watch::Receiver<Durable>,
    stop: watch::Receiver<bool>,
    start: Lsn,
    until: Option<Lsn>,
) -> Result<()> {
    // A source that has nothing to send is silent. Its implementation says how long a
    // healthy one can be; beyond that the connection is taken for dead. Only time spent
    // waiting for the source counts: while the sink is slow the source is not read.
    let silence_limit = source.silence_limit();
    let mut heard = Instant::now();
    let mut me = ReceiverActor {
        source,
        changes,
        durable,
        stop,
        position: start,
        in_transaction: false,
        last_idle: None,
        commit_time: 0,
        env,
    };
    // The sink's checkpoint may be ahead of what the server was told (a stop between the
    // commit and the report). If nothing new arrives, no commit follows that would report
    // it, so it is reported now.
    me.source.report(Durable {
        lsn: start,
        with_events: false,
    });

    loop {
        let began = me.env.begin();
        tokio::select! {
            biased;
            _ = me.stop.changed() => {
                debug!("stop requested");
                break;
            }
            changed = me.durable.changed() => {
                changed.map_err(|_| PeerStopped)?;
                me.report();
            }
            _ = tokio::time::sleep_until(heard + silence_limit.unwrap_or_default()),
                if silence_limit.is_some() =>
            {
                let limit = silence_limit.unwrap_or_default();
                return Err(Error::transient(format!(
                    "the source sent nothing for {} s, not even a keepalive: the connection \
                     is taken for dead",
                    limit.as_secs()
                ))
                .into());
            }
            received = me.source.next() => {
                me.env.end(cdc_core::Stage::Source, began);
                let Some(received) = received? else {
                    // The engine ends a stream by stopping to read it. A source that ends
                    // it has gone away, however politely: start again from the checkpoint.
                    return Err(Error::transient("the source ended the stream").into());
                };
                match received {
                    SourceEvent::Change(change) => {
                        me.track(&change);
                        if !me.send(change).await? {
                            break;
                        }
                    }
                    SourceEvent::KeepAlive { wal_end } => {
                        me.env.meter.record(Measured::WalEnd(wal_end));
                        if let Some(marker) = me.idle(wal_end) {
                            if !me.send(marker).await? {
                                break;
                            }
                        }
                        if until.is_some_and(|until| wal_end >= until) && !me.in_transaction {
                            debug!(wal_end = %lsn(wal_end), "target reached");
                            break;
                        }
                    }
                }
                // After forwarding: the time the mailbox was full is not silence.
                heard = Instant::now();
            }
        }
    }

    // Closing the mailbox lets the Sink Actor store what it has and stop.
    let ReceiverActor {
        source,
        changes,
        mut durable,
        ..
    } = me;
    let env = me.env.clone();
    drop(changes);
    let began = env.begin();
    while durable.changed().await.is_ok() {}
    env.end(cdc_core::Stage::Drain, began);
    let last = *durable.borrow();
    let began = env.begin();
    let closed = tokio::time::timeout(SOURCE_CLOSE_TIMEOUT, source.close(last)).await;
    env.end(cdc_core::Stage::Close, began);
    match closed {
        Ok(closed) => closed?,
        Err(_) => {
            return Err(Error::transient(format!(
                "the source did not close within {} s",
                SOURCE_CLOSE_TIMEOUT.as_secs()
            ))
            .into())
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn idle_marker_rules() {
        let interval = Duration::from_secs(10);
        let long_ago = Some(interval);
        assert!(idle_due(false, 200, 100, None, interval));
        assert!(idle_due(false, 200, 100, long_ago, interval));
        // inside a transaction, nothing new on the server, or too soon after the last marker
        assert!(!idle_due(true, 200, 100, None, interval));
        assert!(!idle_due(false, 100, 100, None, interval));
        let soon = Some(Duration::from_secs(9));
        assert!(!idle_due(false, 200, 100, soon, interval));
    }
}
