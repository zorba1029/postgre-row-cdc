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
use anyhow::{bail, Context, Result};
use pgwire_replication::{
    FeedbackObserver, Lsn, ReplicationClient, ReplicationConfig, ReplicationEvent,
};
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::sync::{mpsc, watch};

/// Upper bound on how long a durable position waits before the server is told.
const STATUS_INTERVAL: Duration = Duration::from_secs(1);
const FINAL_FEEDBACK_TIMEOUT: Duration = Duration::from_secs(10);

struct Receiver {
    client: ReplicationClient,
    decoder: Decoder,
    changes: mpsc::Sender<Change>,
    durable: watch::Receiver<Durable>,
    /// Set once a position that covers stored row events was handed to the client.
    events_acked: Arc<AtomicBool>,
}

impl Receiver {
    fn report(&mut self) {
        let durable = *self.durable.borrow_and_update();
        if durable.with_events {
            self.events_acked.store(true, Ordering::Relaxed);
        }
        self.client.update_applied_lsn(Lsn(durable.lsn));
    }

    /// Waits for room in the Sink's mailbox. Durable positions keep flowing to the server
    /// meanwhile; the client library keeps the connection alive while nothing is read.
    async fn send(&mut self, change: Change) -> Result<()> {
        // A permit borrows the sender; a clone keeps `self` free for `report`.
        let changes = self.changes.clone();
        loop {
            tokio::select! {
                permit = changes.reserve() => {
                    permit.ok().context("sink stopped")?.send(change);
                    return Ok(());
                }
                changed = self.durable.changed() => {
                    changed.ok().context("sink stopped")?;
                    self.report();
                }
            }
        }
    }

    fn decode(&mut self, received: ReplicationEvent) -> Result<Option<Change>> {
        Ok(match received {
            ReplicationEvent::Begin { xid, final_lsn, .. } => {
                Some(self.decoder.begin(xid, final_lsn.as_u64())?)
            }
            ReplicationEvent::Commit { lsn, end_lsn, .. } => {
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

/// Runs until the stream ends or, with `until`, until the server reports that it has sent
/// everything up to that position. Then closes the Sink's mailbox, waits for the Sink to
/// finish, reports its final position and closes the connection.
pub async fn run(
    mut config: ReplicationConfig,
    changes: mpsc::Sender<Change>,
    durable: watch::Receiver<Durable>,
    until: Option<Lsn>,
    crash_at: Option<CrashAt>,
) -> Result<()> {
    let events_acked = Arc::new(AtomicBool::new(false));
    config = config.with_status_interval(STATUS_INTERVAL);
    if crash_at == Some(CrashAt::AfterFeedback) {
        let acked = events_acked.clone();
        // Called after a status update that advanced the reported position was written.
        config = config.with_feedback_observer(FeedbackObserver::new(move |_| {
            if acked.load(Ordering::Relaxed) {
                std::process::exit(86)
            }
        }));
    }
    let mut client = ReplicationClient::connect(config).await?;
    client.wait_started().await?;
    let mut me = Receiver {
        client,
        decoder: Decoder::default(),
        changes,
        durable,
        events_acked,
    };

    loop {
        tokio::select! {
            received = me.client.recv() => {
                let Some(received) = received? else { break };
                if let (Some(until), ReplicationEvent::KeepAlive { wal_end, .. }) = (until, &received) {
                    if *wal_end >= until && !me.decoder.in_transaction() {
                        break;
                    }
                }
                if let Some(change) = me.decode(received)? {
                    me.send(change).await?;
                }
            }
            changed = me.durable.changed() => {
                changed.ok().context("sink stopped")?;
                me.report();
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
        eprintln!("final position was not reported to the server in time");
    }
    client.shutdown().await?;
    Ok(())
}
