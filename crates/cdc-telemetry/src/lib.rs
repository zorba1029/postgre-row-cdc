//! Log output for both binaries: one line per event on stderr, so stdout carries only what a
//! command returns (`producer create` prints an id, `consumer inspect` prints stored events).
//!
//! `RUST_LOG` selects what is shown, e.g. `RUST_LOG=debug`, `RUST_LOG=warn` or
//! `RUST_LOG=info,sink_postgres=trace`. Without it the level is `info`.
pub mod metrics;

use std::io::{stderr, IsTerminal};
use tracing::Level;
use tracing_subscriber::{
    fmt::time::{ChronoLocal, ChronoUtc},
    EnvFilter,
};

/// Local time with milliseconds. Fixed width, so lines of several processes sort by time.
const TIME_FORMAT: &str = "%Y-%m-%d %H:%M:%S%.3f";

/// How a line of the log is written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    /// `time LEVEL span: target: message field=value ...`. The scripts of this repository
    /// read these lines.
    Text,
    /// One JSON object a line: `timestamp` (UTC), `level`, `target`, `message`, the fields
    /// of the event beside them, and `span` with the fields of the span it happened in.
    Json,
}

/// Call once at the start of `main`. A directive in `RUST_LOG` that cannot be parsed is
/// reported on stderr and skipped.
pub fn init() {
    init_as(Format::Text)
}

pub fn init_as(format: Format) {
    let filter = EnvFilter::builder()
        .with_default_directive(Level::INFO.into())
        .from_env_lossy();
    let builder = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(stderr);
    match format {
        Format::Text => builder
            // Colour only for a person at a terminal; a redirected log stays plain text.
            .with_ansi(stderr().is_terminal())
            .with_timer(ChronoLocal::new(TIME_FORMAT.into()))
            .init(),
        Format::Json => builder
            .json()
            .flatten_event(true)
            .with_current_span(true)
            .with_span_list(false)
            .with_timer(ChronoUtc::rfc_3339())
            .init(),
    }
}
