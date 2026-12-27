//! A source that makes up transactions from a few numbers, so that the checker can work out
//! what must be in the topic without reading anything else. It stands in for the replication
//! stream: the experiment is about the sink.
use cdc_core::{
    Change, Column, Durable, Error, Lsn, Old, Relation, RowOp, Source, SourceEvent, Tuple, Value,
};
use std::{sync::Arc, time::Duration};
use tokio::time::{sleep_until, Instant};

/// Where the made-up WAL starts.
pub const ORIGIN: Lsn = 0x1_0000_0000;
/// WAL one transaction takes.
const STEP: Lsn = 0x1000;

#[derive(Debug, Clone, Copy)]
pub struct Shape {
    pub transactions: u64,
    /// Rows in every transaction.
    pub rows: u64,
    /// Bytes of filler in every row.
    pub payload: usize,
    /// Time between two transactions.
    pub pace: Duration,
}

impl Shape {
    pub fn wal_end(&self) -> Lsn {
        ORIGIN + self.transactions * STEP
    }

    /// A made-up commit time, the same in every run.
    pub fn commit_time(n: u64) -> i64 {
        n as i64
    }

    pub fn commit_lsn(n: u64) -> Lsn {
        ORIGIN + n * STEP + STEP - 8
    }

    fn end_lsn(n: u64) -> Lsn {
        ORIGIN + (n + 1) * STEP
    }

    /// The transaction a commit LSN belongs to.
    pub fn transaction_of(&self, commit_lsn: Lsn) -> Option<u64> {
        let n = commit_lsn.checked_sub(ORIGIN)? / STEP;
        (n < self.transactions && Self::commit_lsn(n) == commit_lsn).then_some(n)
    }

    /// Transactions that end at or before `position`.
    pub fn transactions_until(&self, position: Lsn) -> u64 {
        (position.saturating_sub(ORIGIN) / STEP).min(self.transactions)
    }

    pub fn events(&self) -> u64 {
        self.transactions * self.rows
    }

    /// Number of the row among all rows; also its `id`.
    pub fn ordinal(&self, transaction: u64, row: u64) -> u64 {
        transaction * self.rows + row
    }

    pub fn tuple(&self, ordinal: u64) -> Tuple {
        let text = |s: String| Value::Text(s);
        vec![
            text(ordinal.to_string()),
            text(format!("customer-{}", ordinal % 97)),
            text((ordinal % 10_000).to_string()),
            text("new".into()),
            text(format!("{ordinal}-{}", "x".repeat(self.payload))),
        ]
    }
}

pub fn relation() -> Arc<Relation> {
    let column = |name: &str, is_key| Column {
        name: name.into(),
        type_oid: 25,
        type_name: "text".into(),
        type_mod: -1,
        is_key,
    };
    Arc::new(Relation {
        oid: 16384,
        schema: "public".into(),
        name: "orders".into(),
        identity: b'f',
        columns: vec![
            column("id", true),
            column("customer", false),
            column("amount_cents", false),
            column("status", false),
            column("note", false),
        ],
    })
}

enum Next {
    Begin,
    Row(u64),
    Commit,
}

pub struct GenSource {
    shape: Shape,
    relation: Arc<Relation>,
    transaction: u64,
    next: Next,
    /// When the next transaction, or the next keepalive after the last one, is due. Kept
    /// here so that a dropped `next` does not start the wait again.
    due: Option<Instant>,
}

impl GenSource {
    /// Sends the transactions that end after `start`.
    pub fn new(shape: Shape, start: Lsn) -> Self {
        Self {
            shape,
            relation: relation(),
            transaction: shape.transactions_until(start),
            next: Next::Begin,
            due: None,
        }
    }

    async fn wait(&mut self, time: Duration) {
        if time.is_zero() {
            return;
        }
        let due = *self.due.get_or_insert_with(|| Instant::now() + time);
        sleep_until(due).await;
        self.due = None;
    }
}

impl Source for GenSource {
    async fn next(&mut self) -> Result<Option<SourceEvent>, Error> {
        let n = self.transaction;
        if n >= self.shape.transactions {
            self.wait(Duration::from_millis(200)).await;
            return Ok(Some(SourceEvent::KeepAlive {
                wal_end: self.shape.wal_end(),
            }));
        }
        let change = match self.next {
            Next::Begin => {
                self.wait(self.shape.pace).await;
                self.next = if self.shape.rows == 0 {
                    Next::Commit
                } else {
                    Next::Row(0)
                };
                Change::Begin {
                    xid: 1000 + n as u32,
                    final_lsn: Shape::commit_lsn(n),
                    commit_time: Shape::commit_time(n),
                }
            }
            Next::Row(row) => {
                self.next = if row + 1 == self.shape.rows {
                    Next::Commit
                } else {
                    Next::Row(row + 1)
                };
                Change::Row {
                    lsn: Shape::commit_lsn(n),
                    relation: self.relation.clone(),
                    op: RowOp::Insert,
                    old: Old::None,
                    new: Some(self.shape.tuple(self.shape.ordinal(n, row))),
                }
            }
            Next::Commit => {
                self.next = Next::Begin;
                self.transaction += 1;
                Change::Commit {
                    commit_lsn: Shape::commit_lsn(n),
                    end_lsn: Shape::end_lsn(n),
                }
            }
        };
        Ok(Some(SourceEvent::Change(change)))
    }

    fn report(&mut self, _: Durable) {}

    /// The generator is not a connection: there is nothing that could be dead.
    fn silence_limit(&self) -> Option<Duration> {
        None
    }

    async fn close(self, _: Durable) -> Result<(), Error> {
        Ok(())
    }
}
