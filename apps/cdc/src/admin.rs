//! What a running pipeline shows of itself (notes/v0.8-spec.md 3.2, 3.4): the sums of its
//! work, a line of them in the log now and then, and, where an address is given, three
//! pages over HTTP. Nothing here changes the pipeline: a request is answered from the sums.
use anyhow::{Context, Result};
use cdc_core::{lsn, Measured, Meter};
use cdc_telemetry::metrics::{Counters, Phase, Totals};
use http_body_util::Full;
use hyper::{body::Bytes, header::CONTENT_TYPE, service::service_fn, Method, Request, Response};
use hyper_util::rt::TokioIo;
use std::{convert::Infallible, net::SocketAddr, sync::Arc, time::Duration};
use tokio::net::TcpListener;
use tracing::{debug, info, warn};

/// The pipeline's meter: every measurement goes into the sums.
pub struct Counting(pub Arc<Counters>);

impl Meter for Counting {
    fn record(&self, measured: Measured) {
        let counters = &self.0;
        match measured {
            Measured::Phase(phase) => counters.phase(match phase {
                cdc_core::Phase::Starting => Phase::Starting,
                cdc_core::Phase::Snapshot => Phase::Snapshot,
                cdc_core::Phase::Streaming => Phase::Streaming,
                cdc_core::Phase::Waiting => Phase::Waiting,
            }),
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
/// wrong setting, and ends the start.
pub async fn listen(address: &str) -> Result<TcpListener> {
    let address: SocketAddr = address
        .parse()
        .with_context(|| format!("the address to listen on ({address}): host:port"))?;
    let listener = TcpListener::bind(address)
        .await
        .with_context(|| format!("listening on {address}"))?;
    info!(address = %listener.local_addr()?, "status and metrics over HTTP: /metrics, /status, /health");
    Ok(listener)
}

/// Answers requests until the process ends. A connection that fails is that client's.
pub async fn serve(listener: TcpListener, counters: Arc<Counters>) {
    loop {
        let (stream, peer) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(e) => {
                warn!(error = %e, "accepting a connection to the status address");
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }
        };
        let counters = counters.clone();
        tokio::spawn(async move {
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
                .header_read_timeout(Duration::from_secs(10))
                .timer(hyper_util::rt::TokioTimer::new())
                .serve_connection(TokioIo::new(stream), service);
            if let Err(e) = served.await {
                debug!(%peer, error = %e, "a request to the status address failed");
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
