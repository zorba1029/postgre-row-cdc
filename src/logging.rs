//! Log output for both binaries: one line per event on stderr, so stdout carries only what a
//! command returns (`producer create` prints an id, `consumer inspect` prints stored events).
//!
//! `RUST_LOG` selects what is shown, e.g. `RUST_LOG=debug`, `RUST_LOG=warn` or
//! `RUST_LOG=info,pg_row_cdc::sink=trace`. Without it the level is `info`.
use std::io::{stderr, IsTerminal};
use tracing::Level;
use tracing_subscriber::{fmt::time::ChronoLocal, EnvFilter};

/// Local time with milliseconds. Fixed width, so lines of several processes sort by time.
const TIME_FORMAT: &str = "%Y-%m-%d %H:%M:%S%.3f";

/// Call once at the start of `main`. A directive in `RUST_LOG` that cannot be parsed is
/// reported on stderr and skipped.
pub fn init() {
    let filter = EnvFilter::builder()
        .with_default_directive(Level::INFO.into())
        .from_env_lossy();
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(stderr)
        // Colour only for a person at a terminal; a redirected log stays plain text.
        .with_ansi(stderr().is_terminal())
        .with_timer(ChronoLocal::new(TIME_FORMAT.into()))
        .init();
}
