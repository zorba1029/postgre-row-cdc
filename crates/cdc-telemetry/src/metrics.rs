//! The sums of what a pipeline says of its work, and their text in the format Prometheus
//! reads (notes/v0.8-spec.md 3.2). Nothing here knows the pipeline: whoever is told by it
//! calls the methods, and whoever is asked for the numbers calls `render`.
//!
//! Counters are atomics; a reader may see a commit's rows without its transactions for a
//! moment, which a sum over time does not care about.
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicI64, AtomicU64, AtomicU8, Ordering::Relaxed},
        Mutex,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

/// Upper bounds of the histogram of commit times, in seconds.
pub const COMMIT_BUCKETS: [f64; 12] = [
    0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 5.0, 30.0,
];

/// What the pipeline is doing, as `cdc_phase` shows it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Phase {
    Starting = 0,
    Snapshot = 1,
    Streaming = 2,
    Waiting = 3,
}

impl Phase {
    pub const ALL: [Phase; 4] = [
        Phase::Starting,
        Phase::Snapshot,
        Phase::Streaming,
        Phase::Waiting,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Phase::Starting => "starting",
            Phase::Snapshot => "snapshot",
            Phase::Streaming => "streaming",
            Phase::Waiting => "waiting",
        }
    }
}

fn now_micros() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_micros() as i64)
}

#[derive(Debug, Default)]
pub struct Counters {
    rows_received: AtomicU64,
    transactions_received: AtomicU64,
    rows_committed: AtomicU64,
    transactions_committed: AtomicU64,
    commits: AtomicU64,
    commit_buckets: [AtomicU64; COMMIT_BUCKETS.len()],
    commit_micros: AtomicU64,
    backpressure_micros: AtomicU64,
    /// The end of the source's WAL as the source last said, and the position the sink holds.
    wal_end: AtomicU64,
    checkpoint: AtomicU64,
    /// Source transactions received in this run of the pipeline and not committed yet,
    pending: AtomicU64,
    /// and when the oldest of them committed on the source (microseconds since 1970; 0:
    /// none is waiting).
    oldest_pending: AtomicI64,
    /// When the sink last committed, by this machine's clock (microseconds since 1970).
    last_commit: AtomicI64,
    snapshot_rows: Mutex<BTreeMap<u32, u64>>,
    snapshot_chunks: AtomicU64,
    snapshot_tables_done: AtomicU64,
    restarts: AtomicU64,
    phase: AtomicU8,
    /// Time spent in each stage, in nanoseconds (a stage of one row takes less than a
    /// microsecond), and how often it was measured. All 0 unless stages are measured.
    stage_nanos: [AtomicU64; STAGES.len()],
    stage_count: [AtomicU64; STAGES.len()],
}

/// The stages of the pipeline whose time is summed when it is asked for, in the order the
/// pipeline numbers them (`cdc_core::Stage`): the first eight make up the time of the two
/// actors, the others are parts of them.
pub const STAGES: [&str; 12] = [
    "source", "mailbox", "write", "commit", "drain", "close", "prepare", "shut", "decode",
    "encode", "exchange", "finish",
];

/// What `/status` and the line of statistics show: the sums at one moment.
#[derive(Debug, Clone, PartialEq)]
pub struct Totals {
    pub phase: Phase,
    pub rows_received: u64,
    pub transactions_received: u64,
    pub rows_committed: u64,
    pub transactions_committed: u64,
    pub commits: u64,
    pub commit_micros: u64,
    pub backpressure_micros: u64,
    pub wal_end: u64,
    pub checkpoint: u64,
    pub lag_bytes: u64,
    pub lag_seconds: f64,
    pub restarts: u64,
    pub snapshot_rows: u64,
    pub snapshot_tables_done: u64,
    /// Nanoseconds and number of measurements of each of [`STAGES`].
    pub stages: [(u64, u64); STAGES.len()],
}

impl Counters {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn phase(&self, phase: Phase) {
        self.phase.store(phase as u8, Relaxed);
        if phase != Phase::Streaming {
            // What a run had received and not committed is received again by the next one.
            self.pending.store(0, Relaxed);
            self.oldest_pending.store(0, Relaxed);
        }
    }

    pub fn row(&self) {
        self.rows_received.fetch_add(1, Relaxed);
    }

    /// A source transaction was received; `commit_time`: when it committed on the source.
    pub fn transaction(&self, commit_time: i64) {
        self.transactions_received.fetch_add(1, Relaxed);
        if self.pending.fetch_add(1, Relaxed) == 0 {
            self.oldest_pending.store(commit_time.max(1), Relaxed);
        }
    }

    pub fn waited(&self, time: Duration) {
        self.backpressure_micros
            .fetch_add(time.as_micros() as u64, Relaxed);
    }

    pub fn wal_end(&self, position: u64) {
        self.wal_end.fetch_max(position, Relaxed);
    }

    pub fn committed(
        &self,
        rows: u64,
        transactions: u64,
        took: Duration,
        end: u64,
        commit_time: Option<i64>,
    ) {
        self.rows_committed.fetch_add(rows, Relaxed);
        self.transactions_committed.fetch_add(transactions, Relaxed);
        self.commits.fetch_add(1, Relaxed);
        self.commit_micros
            .fetch_add(took.as_micros() as u64, Relaxed);
        let seconds = took.as_secs_f64();
        if let Some(bucket) = COMMIT_BUCKETS.iter().position(|bound| seconds <= *bound) {
            self.commit_buckets[bucket].fetch_add(1, Relaxed);
        }
        self.checkpoint.fetch_max(end, Relaxed);
        // A position the sink holds is one the source has.
        self.wal_end.fetch_max(end, Relaxed);
        self.last_commit.store(now_micros(), Relaxed);
        // The Receiver Actor counts a transaction before the Sink Actor commits it.
        let mut before = self.pending.load(Relaxed);
        let left = loop {
            let left = before.saturating_sub(transactions);
            match self
                .pending
                .compare_exchange_weak(before, left, Relaxed, Relaxed)
            {
                Ok(_) => break left,
                Err(now) => before = now,
            }
        };
        match (left, commit_time) {
            (0, _) => self.oldest_pending.store(0, Relaxed),
            // Those that still wait committed after the last one of this batch.
            (_, Some(time)) => self.oldest_pending.store(time.max(1), Relaxed),
            (_, None) => {}
        }
    }

    pub fn chunk(&self, table: u32, rows: u64) {
        self.snapshot_chunks.fetch_add(1, Relaxed);
        *self.snapshot_rows.lock().unwrap().entry(table).or_default() += rows;
    }

    pub fn table_done(&self) {
        self.snapshot_tables_done.fetch_add(1, Relaxed);
    }

    pub fn restart(&self) {
        self.restarts.fetch_add(1, Relaxed);
    }

    /// `stage`: its place in [`STAGES`].
    pub fn stage(&self, stage: usize, took: Duration) {
        if let (Some(nanos), Some(count)) =
            (self.stage_nanos.get(stage), self.stage_count.get(stage))
        {
            nanos.fetch_add(took.as_nanos() as u64, Relaxed);
            count.fetch_add(1, Relaxed);
        }
    }

    /// How long the oldest transaction that was received and is not committed has waited
    /// since it committed on the source. 0 while none waits: a quiet source is not behind.
    /// The two clocks are those of two machines.
    fn lag_seconds(&self) -> f64 {
        match self.oldest_pending.load(Relaxed) {
            0 => 0.0,
            oldest => ((now_micros() - oldest).max(0) as f64) / 1e6,
        }
    }

    pub fn totals(&self) -> Totals {
        let (wal_end, checkpoint) = (self.wal_end.load(Relaxed), self.checkpoint.load(Relaxed));
        let phase = Phase::ALL[usize::from(self.phase.load(Relaxed)).min(3)];
        Totals {
            phase,
            rows_received: self.rows_received.load(Relaxed),
            transactions_received: self.transactions_received.load(Relaxed),
            rows_committed: self.rows_committed.load(Relaxed),
            transactions_committed: self.transactions_committed.load(Relaxed),
            commits: self.commits.load(Relaxed),
            commit_micros: self.commit_micros.load(Relaxed),
            backpressure_micros: self.backpressure_micros.load(Relaxed),
            wal_end,
            checkpoint,
            // Before the first commit of this process the position is not known here.
            lag_bytes: match checkpoint {
                0 => 0,
                _ => wal_end.saturating_sub(checkpoint),
            },
            lag_seconds: self.lag_seconds(),
            restarts: self.restarts.load(Relaxed),
            snapshot_rows: self.snapshot_rows.lock().unwrap().values().sum(),
            snapshot_tables_done: self.snapshot_tables_done.load(Relaxed),
            stages: std::array::from_fn(|n| {
                (
                    self.stage_nanos[n].load(Relaxed),
                    self.stage_count[n].load(Relaxed),
                )
            }),
        }
    }

    /// The text `GET /metrics` answers with. `version`: of the program.
    pub fn render(&self, version: &str) -> String {
        use std::fmt::Write;
        let totals = self.totals();
        let mut out = String::new();
        let mut metric = |name: &str, kind: &str, help: &str, value: String| {
            let _ = writeln!(
                out,
                "# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {value}"
            );
        };
        let seconds = |micros: u64| format!("{:.6}", micros as f64 / 1e6);
        metric(
            "cdc_rows_received_total",
            "counter",
            "Row changes received from the source.",
            totals.rows_received.to_string(),
        );
        metric(
            "cdc_transactions_received_total",
            "counter",
            "Source transactions received to their end.",
            totals.transactions_received.to_string(),
        );
        metric(
            "cdc_rows_committed_total",
            "counter",
            "Events handed to the sink in commits that succeeded.",
            totals.rows_committed.to_string(),
        );
        metric(
            "cdc_transactions_committed_total",
            "counter",
            "Source transactions that ended in a commit of the sink.",
            totals.transactions_committed.to_string(),
        );
        metric(
            "cdc_backpressure_seconds_total",
            "counter",
            "Time the receiver waited for room in the sink's mailbox.",
            seconds(totals.backpressure_micros),
        );
        metric(
            "cdc_source_wal_end_lsn",
            "gauge",
            "End of the source's WAL as the source last said.",
            totals.wal_end.to_string(),
        );
        metric(
            "cdc_checkpoint_lsn",
            "gauge",
            "Position the sink holds (0 before the first commit of this process).",
            totals.checkpoint.to_string(),
        );
        metric(
            "cdc_lag_bytes",
            "gauge",
            "WAL between the sink's position and the end the source last said.",
            totals.lag_bytes.to_string(),
        );
        metric(
            "cdc_lag_seconds",
            "gauge",
            "Age of the oldest transaction received and not committed; 0 while none waits.",
            format!("{:.3}", totals.lag_seconds),
        );
        metric(
            "cdc_last_commit_timestamp_seconds",
            "gauge",
            "When the sink last committed (0: not in this process).",
            format!("{:.3}", self.last_commit.load(Relaxed) as f64 / 1e6),
        );
        metric(
            "cdc_snapshot_chunks_total",
            "counter",
            "Chunks of snapshots stored.",
            self.snapshot_chunks.load(Relaxed).to_string(),
        );
        metric(
            "cdc_snapshot_tables_done_total",
            "counter",
            "Tables whose snapshot was completed.",
            totals.snapshot_tables_done.to_string(),
        );
        metric(
            "cdc_restarts_total",
            "counter",
            "Runs of the pipeline that ended with an error and were started again.",
            totals.restarts.to_string(),
        );
        // Only a pipeline that measures its stages has them.
        if totals.stages.iter().any(|(_, count)| *count > 0) {
            let _ = writeln!(
                out,
                "# HELP cdc_stage_seconds_total Time spent in a stage of the pipeline.\n\
                 # TYPE cdc_stage_seconds_total counter"
            );
            for (name, (nanos, _)) in STAGES.iter().zip(totals.stages) {
                let seconds = nanos as f64 / 1e9;
                let _ = writeln!(
                    out,
                    "cdc_stage_seconds_total{{stage=\"{name}\"}} {seconds:.6}"
                );
            }
            let _ = writeln!(
                out,
                "# HELP cdc_stage_measurements_total Times a stage was measured.\n\
                 # TYPE cdc_stage_measurements_total counter"
            );
            for (name, (_, count)) in STAGES.iter().zip(totals.stages) {
                let _ = writeln!(
                    out,
                    "cdc_stage_measurements_total{{stage=\"{name}\"}} {count}"
                );
            }
        }
        let _ = writeln!(
            out,
            "# HELP cdc_snapshot_rows_total Rows of snapshots stored, by the table's OID.\n\
             # TYPE cdc_snapshot_rows_total counter"
        );
        for (table, rows) in self.snapshot_rows.lock().unwrap().iter() {
            let _ = writeln!(out, "cdc_snapshot_rows_total{{table=\"{table}\"}} {rows}");
        }
        let _ = writeln!(
            out,
            "# HELP cdc_commit_seconds Time of one commit of the sink.\n\
             # TYPE cdc_commit_seconds histogram"
        );
        let mut below = 0;
        for (bound, bucket) in COMMIT_BUCKETS.iter().zip(&self.commit_buckets) {
            below += bucket.load(Relaxed);
            let _ = writeln!(out, "cdc_commit_seconds_bucket{{le=\"{bound}\"}} {below}");
        }
        let _ = writeln!(
            out,
            "cdc_commit_seconds_bucket{{le=\"+Inf\"}} {}\ncdc_commit_seconds_sum {}\n\
             cdc_commit_seconds_count {}",
            totals.commits,
            seconds(totals.commit_micros),
            totals.commits
        );
        let _ = writeln!(
            out,
            "# HELP cdc_phase What the pipeline is doing: 1 for the phase it is in.\n\
             # TYPE cdc_phase gauge"
        );
        for phase in Phase::ALL {
            let on = u8::from(phase == totals.phase);
            let _ = writeln!(out, "cdc_phase{{phase=\"{}\"}} {on}", phase.name());
        }
        let _ = writeln!(
            out,
            "# HELP cdc_up 1 while both actors run or a snapshot is read.\n# TYPE cdc_up gauge\n\
             cdc_up {}\n# HELP cdc_build_info The program.\n# TYPE cdc_build_info gauge\n\
             cdc_build_info{{version=\"{version}\"}} 1",
            u8::from(matches!(totals.phase, Phase::Streaming | Phase::Snapshot))
        );
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: Duration = Duration::from_millis(1);

    #[test]
    fn a_quiet_pipeline_is_not_behind() {
        let counters = Counters::new();
        counters.phase(Phase::Streaming);
        counters.committed(0, 0, MS, 100, None);
        counters.wal_end(180);
        let totals = counters.totals();
        // The source's WAL moved, by something that is not a change of a published table.
        assert_eq!(totals.lag_bytes, 80);
        assert_eq!(totals.lag_seconds, 0.0);
    }

    #[test]
    fn the_lag_is_the_age_of_the_oldest_transaction_that_waits() {
        let counters = Counters::new();
        counters.phase(Phase::Streaming);
        let long_ago = now_micros() - 5_000_000;
        counters.transaction(long_ago);
        counters.transaction(long_ago + 1_000_000);
        counters.transaction(long_ago + 2_000_000);
        assert!((5.0..6.0).contains(&counters.totals().lag_seconds));
        // Two of them are committed: the third committed after the second.
        counters.committed(4, 2, MS, 200, Some(long_ago + 1_000_000));
        assert!((4.0..5.0).contains(&counters.totals().lag_seconds));
        counters.committed(1, 1, MS, 300, Some(long_ago + 2_000_000));
        assert_eq!(counters.totals().lag_seconds, 0.0);
        // A run that ends takes what it had received with it.
        counters.transaction(long_ago);
        counters.phase(Phase::Waiting);
        assert_eq!(counters.totals().lag_seconds, 0.0);
    }

    #[test]
    fn the_text_has_every_commit_in_one_bucket_and_all_below() {
        let counters = Counters::new();
        counters.committed(3, 1, Duration::from_micros(700), 10, None);
        counters.committed(2, 1, Duration::from_millis(40), 20, None);
        counters.committed(1, 1, Duration::from_secs(60), 30, None);
        counters.chunk(16385, 500);
        let text = counters.render("0.0.0");
        for line in [
            "cdc_rows_committed_total 6",
            "cdc_commit_seconds_bucket{le=\"0.001\"} 1",
            "cdc_commit_seconds_bucket{le=\"0.05\"} 2",
            "cdc_commit_seconds_bucket{le=\"30\"} 2",
            "cdc_commit_seconds_bucket{le=\"+Inf\"} 3",
            "cdc_commit_seconds_count 3",
            "cdc_checkpoint_lsn 30",
            "cdc_snapshot_rows_total{table=\"16385\"} 500",
            "cdc_phase{phase=\"starting\"} 1",
            "cdc_up 0",
            "cdc_build_info{version=\"0.0.0\"} 1",
        ] {
            assert!(text.lines().any(|l| l == line), "{line} is not in:\n{text}");
        }
        // Every sample line is a name, perhaps labels, and a number.
        for line in text.lines().filter(|l| !l.starts_with('#')) {
            let (_, value) = line.rsplit_once(' ').expect(line);
            assert!(value.parse::<f64>().is_ok(), "{line}");
        }
    }
}
