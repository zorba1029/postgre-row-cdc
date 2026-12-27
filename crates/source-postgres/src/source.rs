//! The replication connection as a [`Source`]: receives, decodes and reports positions.
use crate::{
    classify,
    pgoutput::{from_postgres_time, Decoder},
    streaming::{self, replication_config},
};
use anyhow::Result;
use cdc_core::{Durable, Error, Point, Probe, Source, SourceEvent};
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
/// The client writes to an idle server only this often of its own accord, so that the
/// server, not hearing from it, asks. See [`PgSource::connect`].
const QUIET_CLIENT: Duration = Duration::from_secs(24 * 3600);

pub struct PgSource {
    client: ReplicationClient,
    decoder: Decoder,
    /// Set once a position that covers stored row events was handed to the client.
    events_acked: Arc<AtomicBool>,
    silence_limit: Option<Duration>,
    stages: cdc_core::Stages,
}

impl PgSource {
    /// Starts replication at `start`; 0 means the slot's own position.
    ///
    /// `server_timeout` is the server's `wal_sender_timeout` ([`crate::wal_sender_timeout`]),
    /// and it is what tells a dead connection from an idle one. A server that has not heard
    /// from its client for half that time sends a keepalive and asks for an answer. So the
    /// client stays quiet while nothing changes, the server asks, and the stream is never
    /// silent for longer than about half the timeout. Silence for the whole timeout means
    /// that the server, or the way to it, is gone. Without a timeout on the server
    /// (`None`) nothing can be concluded from silence.
    pub async fn connect(
        url: &str,
        start: u64,
        probe: Arc<dyn Probe>,
        server_timeout: Option<Duration>,
    ) -> Result<Self, Error> {
        Self::start(url, start, probe, server_timeout)
            .await
            .map_err(classify)
    }

    async fn start(
        url: &str,
        start: u64,
        probe: Arc<dyn Probe>,
        server_timeout: Option<Duration>,
    ) -> Result<Self> {
        let events_acked = Arc::new(AtomicBool::new(false));
        let acked = events_acked.clone();
        let mut config = replication_config(url, Lsn(start))?;
        if server_timeout.is_some() {
            // A raised position is still sent within STATUS_INTERVAL.
            config = config.with_wakeup_interval(QUIET_CLIENT);
        } else {
            warn!("wal_sender_timeout is 0 on the source: a dead connection cannot be told from an idle one");
        }
        let config = config
            .with_status_interval(STATUS_INTERVAL)
            .with_buffer_size(CLIENT_BUFFER)
            // Called after a status update that advanced the reported position was written.
            .with_feedback_observer(FeedbackObserver::new(move |_| {
                if acked.load(Ordering::Relaxed) {
                    probe.reached(Point::AfterFeedback);
                }
            }));
        let client = streaming::open(config).await?;
        debug!(start = %Lsn(start), silence_limit = ?server_timeout, "replication started");
        Ok(Self {
            client,
            decoder: Decoder::default(),
            events_acked,
            silence_limit: server_timeout,
            stages: cdc_core::Stages::default(),
        })
    }

    /// The time of decoding is told to `stages` (`cdc_core::Stage::Decode`).
    pub fn measured(mut self, stages: cdc_core::Stages) -> Self {
        self.stages = stages;
        self
    }

    async fn receive(&mut self) -> Result<Option<SourceEvent>> {
        // Cancel-safe: the only await is the client's `recv`, and decoding is not interrupted.
        loop {
            let Some(received) = self.client.recv().await? else {
                debug!("stream ended by the server");
                return Ok(None);
            };
            trace!(?received, "received");
            let began = self.stages.begin();
            let change = match received {
                ReplicationEvent::Begin {
                    xid,
                    final_lsn,
                    commit_time_micros,
                } => Some(self.decoder.begin(
                    xid,
                    final_lsn.as_u64(),
                    from_postgres_time(commit_time_micros),
                )?),
                ReplicationEvent::Commit { lsn, end_lsn, .. } => {
                    Some(self.decoder.commit(lsn.as_u64(), end_lsn.as_u64())?)
                }
                // A Relation message only fills the decoder's cache.
                ReplicationEvent::XLogData {
                    wal_start, data, ..
                } => self.decoder.decode(wal_start.as_u64(), &data)?,
                // The replication client always asks for logical messages
                // (`pg_logical_emit_message`). They are nobody's row change.
                ReplicationEvent::Message { prefix, .. } => {
                    debug!(%prefix, "logical message dropped");
                    None
                }
                ReplicationEvent::KeepAlive { wal_end, .. } => {
                    return Ok(Some(SourceEvent::KeepAlive {
                        wal_end: wal_end.as_u64(),
                    }))
                }
                ReplicationEvent::StoppedAt { .. } => None,
            };
            self.stages.end(cdc_core::Stage::Decode, began);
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

    fn silence_limit(&self) -> Option<Duration> {
        self.silence_limit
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
