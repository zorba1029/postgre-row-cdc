//! A source that follows the replication contract of PostgreSQL:
//! transactions arrive in commit order, each one whole; after a reconnect the server sends
//! again every transaction that ends after the confirmed position, from its `Begin`; the
//! confirmed position never moves back.
use crate::{script, Record, Script, World};
use cdc_core::{Change, Durable, Error, Lsn, Progress, Source, SourceEvent};
use std::{collections::HashMap, time::Duration};

/// How often the idle server tells its position.
const KEEPALIVE: Duration = Duration::from_secs(1);
/// A healthy server is never silent for longer than this.
const SILENCE_LIMIT: Duration = Duration::from_secs(10);

enum Step {
    /// Possibly a keepalive from the unpublished WAL in front of the transaction.
    Gap,
    Begin,
    Row(usize),
    Commit,
}

pub struct FakeSource {
    world: World,
    /// Index of the transaction being sent.
    transaction: usize,
    step: Step,
    /// The last position handed over that has not reached the server yet.
    handed: Lsn,
    /// The connection is dead without an error: nothing arrives any more.
    silent: bool,
    /// For each table whose snapshot is done, the position it was made at: what the
    /// pipeline must not deliver of the table, it does not hold for long either.
    from: HashMap<u32, Lsn>,
}

impl FakeSource {
    pub(crate) fn open(world: World, start: Lsn) -> Self {
        let (transaction, from) = {
            let mut state = world.state();
            let done = |t: &cdc_core::TableProgress| match t.progress {
                Progress::Done { from, .. } => Some((t.table.oid, from)),
                _ => None,
            };
            let done = state.snapshots.iter().filter_map(done).collect();
            // 0 asks for the slot's own position.
            let from = if start == 0 { state.confirmed } else { start };
            state.in_flight = 0;
            state.record.push(Record::Opened { start, from });
            let transactions = &state.script.transactions;
            (transactions.partition_point(|t| t.end_lsn <= from), done)
        };
        Self {
            world,
            transaction,
            step: Step::Gap,
            handed: 0,
            silent: false,
            from,
        }
    }
}

impl Source for FakeSource {
    async fn next(&mut self) -> Result<Option<SourceEvent>, Error> {
        self.world.pause().await;
        if !self.silent {
            let mut state = self.world.state();
            let faults = state.faults;
            self.silent = state.rng.one_in(faults.source_silent);
            if self.silent {
                state.record.push(Record::SourceSilent);
            }
        }
        if self.silent {
            return std::future::pending().await;
        }
        let done = self.transaction >= self.world.state().script.transactions.len();
        if done {
            tokio::time::sleep(KEEPALIVE).await;
        }
        // No await below: a cancelled call has changed nothing.
        let world = self.world.clone();
        let mut state = world.state();
        let faults = state.faults;
        if !state.rng.one_in(faults.report_delayed) {
            state.confirm(self.handed);
        }
        if state.slot_lost {
            return Err(Error::fatal(
                "fake server: can no longer get changes from replication slot",
            ));
        }
        state.reach()?;
        if state.rng.one_in(faults.source_lost) {
            state.record.push(Record::SourceLost);
            return Err(Error::transient("fake source: connection lost"));
        }
        if done {
            let wal_end = state.script.wal_end;
            return Ok(Some(SourceEvent::KeepAlive { wal_end }));
        }
        let (tx, commit_lsn, end_lsn, rows) = {
            let t = &state.script.transactions[self.transaction];
            (t.tx(), t.commit_lsn, t.end_lsn, t.steps.len())
        };
        let begin = SourceEvent::Change(Change::Begin {
            xid: tx.xid,
            final_lsn: commit_lsn,
            commit_time: tx.commit_time,
        });
        let after_begin = if rows == 0 {
            Step::Commit
        } else {
            Step::Row(0)
        };
        let change = match self.step {
            Step::Gap => {
                if state.rng.one_in(3) {
                    // Any position the server may have sent up to: every transaction that
                    // ended before it has been sent, this one has not committed before it.
                    let before = match self.transaction.checked_sub(1) {
                        Some(previous) => state.script.transactions[previous].end_lsn,
                        None => state.script.origin,
                    };
                    self.step = Step::Begin;
                    let wal_end = state.rng.between(before, commit_lsn);
                    return Ok(Some(SourceEvent::KeepAlive { wal_end }));
                }
                self.step = after_begin;
                return Ok(Some(begin));
            }
            Step::Begin => {
                self.step = after_begin;
                return Ok(Some(begin));
            }
            Step::Row(_) if state.rng.one_in(faults.keepalive_in_transaction) => {
                let last = state.script.wal_end;
                let wal_end = state.rng.between(commit_lsn, last);
                return Ok(Some(SourceEvent::KeepAlive { wal_end }));
            }
            Step::Row(index) => {
                self.step = if index + 1 < rows {
                    Step::Row(index + 1)
                } else {
                    Step::Commit
                };
                // A change the pipeline leaves out whole never reaches the sink, which is
                // where the count goes down.
                let left_out = |oid: u32| self.from.get(&oid).is_some_and(|at| commit_lsn < *at);
                let whole = match &state.script.transactions[self.transaction].steps[index] {
                    script::Step::Row(row) => left_out(row.relation.oid),
                    script::Step::Truncate { relations, .. } => {
                        relations.iter().all(|r| left_out(r.oid))
                    }
                };
                if !whole {
                    state.in_flight += 1;
                    state.max_in_flight = state.max_in_flight.max(state.in_flight);
                }
                Script::change(&state.script.transactions[self.transaction], index)
            }
            Step::Commit => {
                self.transaction += 1;
                self.step = Step::Gap;
                Change::Commit {
                    commit_lsn,
                    end_lsn,
                }
            }
        };
        Ok(Some(SourceEvent::Change(change)))
    }

    fn silence_limit(&self) -> Option<Duration> {
        Some(SILENCE_LIMIT)
    }

    fn report(&mut self, durable: Durable) {
        let mut state = self.world.state();
        if durable.lsn > state.durable {
            let at = state.durable;
            state.reports_ahead.push((durable.lsn, at));
        }
        state.record.push(Record::Reported {
            lsn: durable.lsn,
            with_events: durable.with_events,
        });
        self.handed = self.handed.max(durable.lsn);
    }

    async fn close(mut self, durable: Durable) -> Result<(), Error> {
        self.report(durable);
        self.world.pause().await;
        let mut state = self.world.state();
        state.confirm(self.handed);
        state.record.push(Record::SourceClosed { lsn: self.handed });
        Ok(())
    }
}
