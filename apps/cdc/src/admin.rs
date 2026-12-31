//! What a running pipeline shows of itself (notes/v0.8-spec.md 3.2, 3.4): the sums of its
//! work, a line of them in the log now and then, and, where an address is given, three
//! pages over HTTP. Nothing here changes the pipeline: a request is answered from the sums.
use anyhow::{ensure, Context, Result};
use cdc_core::{lsn, Measured, Meter};
use cdc_telemetry::metrics::{Counters, Phase, Totals, STAGES};
use http_body_util::Full;
use hyper::{body::Bytes, header::CONTENT_TYPE, service::service_fn, Method, Request, Response};
use hyper_util::rt::TokioIo;
use std::{
    convert::Infallible,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{net::TcpListener, sync::Semaphore};
use tracing::{debug, info, warn};

/// Requests answered at once; a client beyond them is turned away. The pages have no
/// authentication, so whoever reaches the address must not be able to hold the pipeline's
/// memory or its file descriptors.
const CONNECTIONS: usize = 32;
/// How long one connection may take from its first byte to the last of the answer.
const PATIENCE: Duration = Duration::from_secs(10);
/// The longest head of a request.
const HEAD_BYTES: usize = 16 * 1024;

/// The pipeline's meter: every measurement goes into the sums.
pub struct Counting {
    counters: Arc<Counters>,
    /// When the pipeline entered the phase it is in, and the sums then.
    lap: Mutex<Option<(Instant, Totals)>>,
}

impl Counting {
    pub fn new(counters: Arc<Counters>) -> Self {
        Self {
            counters,
            lap: Mutex::new(None),
        }
    }

    /// The pipeline leaves a phase, for `next` or for good. If it measured its stages
    /// there (`CDC_STAGE_TIMES`), one line of the log says how long the phase took and
    /// where the time went (notes/v0.9-spec.md 3.2; `scripts/stages.sh` reads it).
    pub fn lap(&self, next: bool) {
        let now = self.counters.totals();
        let before = {
            let mut lap = self.lap.lock().unwrap();
            let fresh = next.then(|| (Instant::now(), now.clone()));
            std::mem::replace(&mut *lap, fresh)
        };
        let Some((since, before)) = before else {
            return;
        };
        let stages: Vec<u64> = (now.stages.iter().zip(before.stages))
            .map(|(now, before)| now.0 - before.0)
            .collect();
        if now
            .stages
            .iter()
            .zip(before.stages)
            .all(|(n, b)| n.1 == b.1)
        {
            return;
        }
        let seconds = |nanos: u64| format!("{:.6}", nanos as f64 / 1e9);
        let stages: Vec<String> = (STAGES.iter().zip(stages))
            .map(|(name, nanos)| format!("{name}={}", seconds(nanos)))
            .collect();
        info!(
            phase = %before.phase.name(),
            seconds = %format_args!("{:.6}", since.elapsed().as_secs_f64()),
            rows = now.rows_committed - before.rows_committed,
            transactions = now.transactions_committed - before.transactions_committed,
            commits = now.commits - before.commits,
            snapshot_rows = now.snapshot_rows - before.snapshot_rows,
            waited = %seconds((now.backpressure_micros - before.backpressure_micros) * 1000),
            times = %stages.join(" "),
            "stages"
        );
    }
}

impl Meter for Counting {
    fn record(&self, measured: Measured) {
        let counters = &self.counters;
        match measured {
            Measured::Phase(phase) => {
                counters.phase(match phase {
                    cdc_core::Phase::Starting => Phase::Starting,
                    cdc_core::Phase::Snapshot => Phase::Snapshot,
                    cdc_core::Phase::Streaming => Phase::Streaming,
                    cdc_core::Phase::Waiting => Phase::Waiting,
                });
                self.lap(true);
            }
            Measured::Row => counters.row(),
            Measured::Transaction { commit_time } => counters.transaction(commit_time),
            Measured::Waited(time) => counters.waited(time),
            Measured::WalEnd(position) => counters.wal_end(position),
            Measured::Committed {
                rows,
                transactions,
                took,
                end,
                commit_time,
            } => counters.committed(rows, transactions, took, end, commit_time),
            Measured::Chunk { table, rows, .. } => counters.chunk(table, rows),
            Measured::TableDone { .. } => counters.table_done(),
            Measured::Restart { .. } => counters.restart(),
            Measured::Stage { stage, took } => counters.stage(stage as usize, took),
        }
    }
}

/// One line of the log every `every`: what was done since the line before, and how far
/// behind the pipeline is. For whoever has the log and no collector of metrics.
pub async fn report(counters: Arc<Counters>, every: Duration) {
    let mut before = counters.totals();
    let mut ticks = tokio::time::interval(every);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ticks.tick().await;
    loop {
        ticks.tick().await;
        let now = counters.totals();
        let commits = now.commits - before.commits;
        let commit_micros = now.commit_micros - before.commit_micros;
        info!(
            phase = %now.phase.name(),
            rows = now.rows_committed - before.rows_committed,
            transactions = now.transactions_committed - before.transactions_committed,
            commits,
            commit_ms = %format_args!("{:.1}", commit_micros as f64 / 1e3 / commits.max(1) as f64),
            waited_ms = (now.backpressure_micros - before.backpressure_micros) / 1000,
            checkpoint = %lsn(now.checkpoint),
            lag_bytes = now.lag_bytes,
            lag_s = %format_args!("{:.1}", now.lag_seconds),
            restarts = now.restarts - before.restarts,
            "statistics"
        );
        before = now;
    }
}

/// What `/status` answers with.
fn status(totals: &Totals) -> String {
    serde_json::json!({
        "phase": totals.phase.name(),
        "slot": cdc_core::slot(),
        "publication": cdc_core::publication(),
        "checkpoint": lsn(totals.checkpoint).to_string(),
        "source_wal_end": lsn(totals.wal_end).to_string(),
        "lag_bytes": totals.lag_bytes,
        "lag_seconds": totals.lag_seconds,
        "rows_committed": totals.rows_committed,
        "transactions_committed": totals.transactions_committed,
        "commits": totals.commits,
        "restarts": totals.restarts,
        "snapshot_rows": totals.snapshot_rows,
        "snapshot_tables_done": totals.snapshot_tables_done,
    })
    .to_string()
}

/// The answer to a request: status code, content type, body.
fn answer(counters: &Counters, method: &Method, path: &str) -> (u16, &'static str, String) {
    const TEXT: &str = "text/plain; charset=utf-8";
    if method != Method::GET && method != Method::HEAD {
        return (405, TEXT, "only GET\n".into());
    }
    match path {
        "/metrics" => (
            200,
            "text/plain; version=0.0.4; charset=utf-8",
            counters.render(env!("CARGO_PKG_VERSION")),
        ),
        "/status" => (200, "application/json", status(&counters.totals()) + "\n"),
        // 200 while changes are delivered or a snapshot is read; 503 while the pipeline is
        // starting or waiting to start again.
        "/health" => {
            let phase = counters.totals().phase;
            let code = match phase {
                Phase::Streaming | Phase::Snapshot => 200,
                Phase::Starting | Phase::Waiting => 503,
            };
            (code, TEXT, format!("{}\n", phase.name()))
        }
        _ => (404, TEXT, "/metrics, /status, /health\n".into()),
    }
}

/// Opens the address. Before the pipeline starts: an address that cannot be opened is a
/// wrong setting, and ends the start. So is one that others can reach, unless that is what
/// was asked for (`admin.allow_remote`): the pages are neither encrypted nor protected.
pub async fn listen(address: &str, allow_remote: bool) -> Result<TcpListener> {
    let address: SocketAddr = address
        .parse()
        .with_context(|| format!("the address to listen on ({address}): host:port"))?;
    ensure!(
        allow_remote || address.ip().is_loopback(),
        "{address} can be reached from other hosts, and the pages have no authentication and \
         no encryption: use 127.0.0.1, or set admin.allow_remote = 1 \
         (CDC_ADMIN_ALLOW_REMOTE) in a network that is trusted"
    );
    let listener = TcpListener::bind(address)
        .await
        .with_context(|| format!("listening on {address}"))?;
    info!(address = %listener.local_addr()?, "status and metrics over HTTP: /metrics, /status, /health");
    Ok(listener)
}

/// Answers requests until the process ends. A connection that fails is that client's.
pub async fn serve(listener: TcpListener, counters: Arc<Counters>) {
    let room = Arc::new(Semaphore::new(CONNECTIONS));
    loop {
        let (stream, peer) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(e) => {
                warn!(error = %e, "accepting a connection to the status address");
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }
        };
        let Ok(place) = room.clone().try_acquire_owned() else {
            debug!(%peer, "too many requests to the status address; this one is turned away");
            continue;
        };
        let counters = counters.clone();
        tokio::spawn(async move {
            let _place = place;
            let service = service_fn(move |request: Request<hyper::body::Incoming>| {
                let (code, kind, body) = answer(&counters, request.method(), request.uri().path());
                let response = Response::builder()
                    .status(code)
                    .header(CONTENT_TYPE, kind)
                    .body(Full::new(Bytes::from(body)))
                    .expect("a status code and a header");
                async move { Ok::<_, Infallible>(response) }
            });
            let served = hyper::server::conn::http1::Builder::new()
                .keep_alive(false)
                .header_read_timeout(PATIENCE)
                .max_buf_size(HEAD_BYTES)
                .timer(hyper_util::rt::TokioTimer::new())
                .serve_connection(TokioIo::new(stream), service);
            // Also a client that does not read its answer is given up.
            match tokio::time::timeout(PATIENCE, served).await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => debug!(%peer, error = %e, "a request to the status address failed"),
                Err(_) => debug!(%peer, "a request to the status address took too long"),
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stages_are_counted_under_the_names_the_pipeline_gives_them() {
        let names: Vec<&str> = cdc_core::Stage::ALL.iter().map(|s| s.name()).collect();
        assert_eq!(names, cdc_telemetry::metrics::STAGES);
        for (place, stage) in cdc_core::Stage::ALL.iter().enumerate() {
            assert_eq!(*stage as usize, place);
        }
        let counters = Arc::new(Counters::new());
        // A pipeline that does not measure its stages has no such metric.
        assert!(!counters.render("0").contains("cdc_stage_seconds_total"));
        Counting::new(counters.clone()).record(Measured::Stage {
            stage: cdc_core::Stage::Encode,
            took: Duration::from_nanos(1_500),
        });
        let page = counters.render("0");
        assert!(page.contains("cdc_stage_seconds_total{stage=\"encode\"} 0.000002"));
        assert!(page.contains("cdc_stage_measurements_total{stage=\"encode\"} 1"));
    }

    #[tokio::test]
    async fn an_address_others_can_reach_has_to_be_asked_for() {
        for address in ["0.0.0.0:0", "[::]:0"] {
            let error = listen(address, false).await.unwrap_err().to_string();
            assert!(error.contains("admin.allow_remote"), "{error}");
        }
        assert!(listen("127.0.0.1:0", false).await.is_ok());
        assert!(listen("0.0.0.0:0", true).await.is_ok());
        assert!(listen("localhost", true).await.is_err());
    }

    #[test]
    fn the_three_pages_and_nothing_else() {
        let counters = Counters::new();
        let get = |path: &str| answer(&counters, &Method::GET, path);
        assert_eq!(get("/metrics").0, 200);
        assert!(get("/metrics").2.contains("cdc_up 0"));
        assert_eq!(get("/status").0, 200);
        assert!(get("/status").2.contains("\"phase\":\"starting\""));
        // Not delivering yet.
        assert_eq!(get("/health").0, 503);
        counters.phase(Phase::Streaming);
        assert_eq!(
            get("/health"),
            (200, "text/plain; charset=utf-8", "streaming\n".into())
        );
        counters.phase(Phase::Waiting);
        assert_eq!(get("/health").0, 503);
        assert_eq!(get("/").0, 404);
        assert_eq!(get("/metrics/x").0, 404);
        assert_eq!(answer(&counters, &Method::POST, "/status").0, 405);
    }
}
