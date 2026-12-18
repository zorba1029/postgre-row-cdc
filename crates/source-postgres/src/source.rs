//! The replication connection as a [`Source`]: receives, decodes and reports positions.
use crate::{classify, pgoutput::Decoder, streaming::replication_config};
use anyhow::{bail, Result};
use cdc_core::{CrashAt, Durable, Error, Source, SourceEvent};
use pgwire_replication::{FeedbackObserver, Lsn, ReplicationClient, ReplicationEvent};
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::Duration,
};
use tracing::{debug, trace, warn};

/// Upper bound on how long a durable position waits before the server is told.
const STATUS_INTERVAL: Duration = Duration::from_secs(1);
/// How long `close` waits for the last position to reach the server.
const FINAL_FEEDBACK_TIMEOUT: Duration = Duration::from_secs(10);
/// Events the client library holds in front of the pipeline.
const CLIENT_BUFFER: usize = 1024;

pub struct PgSource {
    client: ReplicationClient,
    decoder: Decoder,
    /// Set once a position that covers stored row events was handed to the client.
    events_acked: Arc<AtomicBool>,
}

impl PgSource {
    /// Starts replication at `start`; 0 means the slot's own position.
    pub async fn connect(url: &str, start: u64, crash_at: Option<CrashAt>) -> Result<Self, Error> {
        Self::start(url, start, crash_at).await.map_err(classify)
    }

    async fn start(url: &str, start: u64, crash_at: Option<CrashAt>) -> Result<Self> {
        let events_acked = Arc::new(AtomicBool::new(false));
        let mut config = replication_config(url, Lsn(start))?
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
        debug!(start = %Lsn(start), "replication started");
        Ok(Self {
            client,
            decoder: Decoder::default(),
            events_acked,
        })
    }

    async fn receive(&mut self) -> Result<Option<SourceEvent>> {
        // Cancel-safe: the only await is the client's `recv`, and decoding is not interrupted.
        loop {
            let Some(received) = self.client.recv().await? else {
                debug!("stream ended by the server");
                return Ok(None);
            };
            trace!(?received, "received");
            let change = match received {
                ReplicationEvent::Begin { xid, final_lsn, .. } => {
                    Some(self.decoder.begin(xid, final_lsn.as_u64())?)
                }
                ReplicationEvent::Commit { lsn, end_lsn, .. } => {
                    Some(self.decoder.commit(lsn.as_u64(), end_lsn.as_u64())?)
                }
                // A Relation message only fills the decoder's cache.
                ReplicationEvent::XLogData { data, .. } => self.decoder.decode(&data)?,
                ReplicationEvent::Message { prefix, .. } => {
                    bail!("unexpected logical message {prefix}")
                }
                ReplicationEvent::KeepAlive { wal_end, .. } => {
                    return Ok(Some(SourceEvent::KeepAlive {
                        wal_end: wal_end.as_u64(),
                    }))
                }
                ReplicationEvent::StoppedAt { .. } => None,
            };
            if let Some(change) = change {
                return Ok(Some(SourceEvent::Change(change)));
            }
        }
    }

    fn hand_over(&mut self, durable: Durable) {
        if durable.with_events {
            self.events_acked.store(true, Ordering::Relaxed);
        }
        trace!(durable = %Lsn(durable.lsn), with_events = durable.with_events, "position handed to the client");
        self.client.update_applied_lsn(Lsn(durable.lsn));
    }
}

impl Source for PgSource {
    async fn next(&mut self) -> Result<Option<SourceEvent>, Error> {
        self.receive().await.map_err(classify)
    }

    fn report(&mut self, durable: Durable) {
        self.hand_over(durable);
    }

    async fn close(mut self, durable: Durable) -> Result<(), Error> {
        self.hand_over(durable);
        let last = Lsn(durable.lsn);
        let metrics = self.client.metrics();
        let reported = async {
            while metrics.last_applied_lsn() < last {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        // Not fatal: the next start resumes from the sink's checkpoint either way.
        if tokio::time::timeout(FINAL_FEEDBACK_TIMEOUT, reported)
            .await
            .is_err()
        {
            warn!(durable = %last, "final position was not reported to the server in time");
        } else {
            debug!(durable = %last, "final position reported");
        }
        self.client.shutdown().await.map_err(|e| classify(e.into()))
    }
}
