//! What a run does before the stream (notes/v0.7-spec.md 3.1, 3.4): it creates the
//! replication slot when there is none, and reads the tables a snapshot is asked for.
//!
//! One piece of the snapshot is one transaction of the sink: the marker or the rows of a
//! chunk together with the change of the record. A run that is cut short leaves the record
//! at the last piece that was stored, and the next run reads the record first.
use crate::{sink_actor::bounded, supervisor::Stop, Env, SnapshotMode};
use anyhow::{bail, ensure, Context, Result};
use cdc_core::{
    lsn, slot, snapshot_position, Advance, Error, Lsn, Measured, Old, Op, Opened, Piece, Progress,
    Relation, RowEvent, Sink, Snapshot, TableId, TableProgress, Tuple, SNAPSHOT_INDEX,
};
use std::{collections::HashMap, future::Future, sync::Arc, time::Duration};
use tracing::{debug, info, warn};

/// How long the snapshot source may take for one piece, a chunk at most. Reading waits
/// while the sink is slow, but that time is not spent here.
const READ_TIMEOUT: Duration = Duration::from_secs(300);
/// Asking for the tables, and closing.
const CALL_TIMEOUT: Duration = Duration::from_secs(10);

/// What the start check found to do besides the snapshots the sink asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct Task {
    /// There is no slot, and the sink does not say that there ever was one.
    pub create_slot: bool,
    /// The slot is there and the sink has no position: the position of the slot is the one
    /// to start from. A run that created the slot ended before it had recorded that.
    pub record: Option<Lsn>,
}

async fn within<T>(
    limit: Duration,
    what: &str,
    call: impl Future<Output = Result<T, Error>>,
) -> Result<T, Error> {
    match tokio::time::timeout(limit, call).await {
        Ok(result) => result,
        Err(_) => Err(Error::transient(format!(
            "{what} took longer than {} s",
            limit.as_secs()
        ))),
    }
}

struct Writer<K> {
    sink: K,
    /// The record of the sink, kept up with what was stored.
    tables: Vec<TableProgress>,
    /// The next index of the events of each snapshot, by the position it was made at.
    serial: HashMap<Lsn, u64>,
    /// The tables being read, each with the position of its snapshot.
    open: HashMap<u32, (Arc<Relation>, Lsn)>,
    env: Env,
}

impl<K: Sink> Writer<K> {
    fn new(sink: K, tables: Vec<TableProgress>, env: Env) -> Self {
        // Numbers go on where the record says, also for a table that starts again under a
        // snapshot at the same position: a number is never used for two events.
        let mut serial: HashMap<Lsn, u64> = HashMap::new();
        for table in &tables {
            let Some((at, next)) = table.progress.numbered() else {
                continue;
            };
            let known = serial.entry(at).or_insert(SNAPSHOT_INDEX);
            *known = (*known).max(next);
        }
        Self {
            sink,
            tables,
            serial,
            open: HashMap::new(),
            env,
        }
    }

    fn next_index(&mut self, at: Lsn) -> u64 {
        *self.serial.entry(at).or_insert(SNAPSHOT_INDEX)
    }

    async fn write(
        &mut self,
        relation: &Arc<Relation>,
        at: Lsn,
        op: Op,
        new: Option<Tuple>,
    ) -> Result<()> {
        let index = self.serial.entry(at).or_insert(SNAPSHOT_INDEX);
        let event = RowEvent {
            position: snapshot_position(at),
            index: *index,
            lsn: at,
            tx: None,
            relation: relation.clone(),
            op,
            old: Old::None,
            new,
        };
        *index += 1;
        let began = self.env.begin();
        bounded(self.env.settings.sink_call, "write", self.sink.write(event)).await?;
        self.env.end(cdc_core::Stage::Write, began);
        Ok(())
    }

    /// Stores what was written with the change of the record.
    async fn save(&mut self, advance: Advance) -> Result<()> {
        cdc_core::advance(&mut self.tables, &advance)?;
        let call = self.env.settings.sink_call;
        let began = self.env.begin();
        bounded(call, "advance", self.sink.advance(advance)).await?;
        self.env.end(cdc_core::Stage::Commit, began);
        Ok(())
    }

    fn unfinished(&self) -> Vec<TableProgress> {
        let unfinished = |t: &&TableProgress| {
            matches!(
                t.progress,
                Progress::Pending { .. } | Progress::Copying { .. }
            )
        };
        self.tables.iter().filter(unfinished).cloned().collect()
    }

    async fn take(&mut self, piece: Piece) -> Result<()> {
        match piece {
            Piece::Begin {
                relation,
                at,
                resumed,
            } => {
                ensure!(at > 0, "a snapshot at position 0");
                let table = TableId::of(&relation);
                let recorded = self.tables.iter().find(|t| t.table.oid == relation.oid);
                let recorded = recorded
                    .with_context(|| format!("the snapshot of {table} was not asked for"))?;
                match (&recorded.progress, resumed) {
                    (Progress::Copying { at: was, .. }, true) if *was == at => {}
                    (Progress::Pending { .. } | Progress::Copying { .. }, false) => {
                        self.write(&relation, at, Op::SnapshotBegin, None).await?;
                        let next_index = self.next_index(at);
                        let begun = Advance::Begun {
                            table: table.clone(),
                            at,
                            next_index,
                        };
                        self.save(begun).await?;
                    }
                    (progress, _) => bail!(
                        "the snapshot of {table} at {} (resumed: {resumed}) does not follow \
                         from its record {progress:?}",
                        lsn(at)
                    ),
                }
                info!(%table, relation = relation.oid, at = %lsn(at), resumed, "snapshot of a table begins");
                self.open.insert(relation.oid, (relation, at));
            }
            Piece::Chunk { oid, chunk, rows } => {
                let (relation, at) = self.open.get(&oid).cloned().with_context(|| {
                    format!("a chunk of table {oid}, whose snapshot has not begun")
                })?;
                let count = rows.len();
                let began = tokio::time::Instant::now();
                for row in rows {
                    self.write(&relation, at, Op::Read, Some(row)).await?;
                }
                let next_index = self.next_index(at);
                let stored = Advance::Chunk {
                    oid,
                    chunk,
                    next_index,
                };
                self.save(stored).await?;
                self.env.meter.record(Measured::Chunk {
                    table: oid,
                    rows: count as u64,
                    took: began.elapsed(),
                });
                debug!(
                    table = %format_args!("{}.{}", relation.schema, relation.name),
                    chunk,
                    rows = count,
                    "chunk stored"
                );
            }
            Piece::End { oid } => {
                let (relation, at) = self.open.remove(&oid).with_context(|| {
                    format!("the end of table {oid}, whose snapshot has not begun")
                })?;
                self.write(&relation, at, Op::SnapshotEnd, None).await?;
                let next_index = self.next_index(at);
                self.save(Advance::Finished { oid, next_index }).await?;
                self.env.meter.record(Measured::TableDone { table: oid });
                info!(
                    table = %format_args!("{}.{}", relation.schema, relation.name),
                    relation = oid,
                    from = %lsn(at),
                    "snapshot of a table is done"
                );
            }
        }
        Ok(())
    }
}

async fn published<P: Snapshot>(snapshot: &mut P) -> Result<Vec<TableId>> {
    let tables = snapshot.tables();
    let tables = within(
        CALL_TIMEOUT,
        "reading the tables of the publication",
        tables,
    );
    Ok(tables.await?)
}

/// Runs until the slot exists and every table the sink asks for is read, or a stop is
/// requested.
pub(crate) async fn run<P: Snapshot, K: Sink>(
    opened: Opened<P, K>,
    task: Task,
    env: Env,
    stop: &mut Stop<'_, impl Future<Output = ()>>,
) -> Result<()> {
    let settings = env.settings;
    let mut snapshot = opened.snapshot;
    let preparing = env.begin();
    let mut me = Writer::new(opened.sink, opened.tables, env);
    let limit = settings.snapshot_start;
    let mut position = task.record;
    if task.create_slot {
        // The tables are asked for before the slot exists. The other way round, a run that
        // ends in between leaves a slot and a sink without a request: the same as a sink
        // that was started without snapshots.
        if me.tables.is_empty() && settings.snapshot == SnapshotMode::Initial {
            let tables = published(&mut snapshot).await?;
            info!(
                tables = tables.len(),
                "first start: a snapshot of every table is asked for"
            );
            if !tables.is_empty() {
                me.save(Advance::Requested { tables }).await?;
            }
        }
        let created = within(
            limit,
            "creating the replication slot",
            snapshot.create_slot(),
        );
        let at = tokio::select! {
            biased;
            _ = stop.requested() => return Ok(()),
            created = created => created?,
        };
        info!(slot = %slot(), at = %lsn(at), "replication slot created");
        position = Some(at);
    } else if let Some(at) = task.record {
        info!(slot = %slot(), at = %lsn(at), "the sink starts at the position of the slot");
    }
    if let Some(at) = position {
        // A table that was published after the tables were asked for and before the slot
        // existed is in neither: the stream does not have what it held by then, and nobody
        // asked for a snapshot of it. Now that the slot exists, whatever is published later
        // is in the stream from its beginning. The sink gets its position only afterwards,
        // so that a run that ends in between looks again.
        let untouched = me
            .tables
            .iter()
            .all(|table| matches!(table.progress, Progress::Pending { .. }));
        if settings.snapshot == SnapshotMode::Initial && untouched {
            let late: Vec<_> = published(&mut snapshot)
                .await?
                .into_iter()
                .filter(|table| !me.tables.iter().any(|known| known.table.oid == table.oid))
                .collect();
            if !late.is_empty() {
                info!(
                    tables = late.len(),
                    "tables published while the slot was created: a snapshot is asked for"
                );
                me.save(Advance::Requested { tables: late }).await?;
            }
        }
        bounded(settings.sink_call, "commit", me.sink.commit(at)).await?;
    }

    // A table that was dropped or taken out of the publication after its snapshot was asked
    // for can never be read. The others must not wait for it.
    let mut todo = me.unfinished();
    if !todo.is_empty() {
        let published = published(&mut snapshot).await?;
        let gone = |t: &&TableProgress| !published.iter().any(|p| p.oid == t.table.oid);
        let gone: Vec<TableId> = todo.iter().filter(gone).map(|t| t.table.clone()).collect();
        if !gone.is_empty() {
            for table in &gone {
                warn!(
                    %table,
                    relation = table.oid,
                    "a snapshot was asked for a table that the publication does not have any \
                     more: the request is withdrawn"
                );
            }
            me.save(Advance::Withdrawn { tables: gone }).await?;
            todo = me.unfinished();
        }
    }
    if !todo.is_empty() {
        info!(tables = todo.len(), "taking a snapshot");
        let started = within(limit, "starting the snapshot", snapshot.start(todo));
        tokio::select! {
            biased;
            _ = stop.requested() => return Ok(()),
            started = started => started?,
        }
        me.env.end(cdc_core::Stage::Prepare, preparing);
        loop {
            let began = me.env.begin();
            let piece = tokio::select! {
                biased;
                _ = stop.requested() => break,
                piece = within(READ_TIMEOUT, "reading the snapshot", snapshot.next()) => piece?,
            };
            me.env.end(cdc_core::Stage::Source, began);
            let Some(piece) = piece else {
                let left = me.unfinished();
                ensure!(
                    left.is_empty(),
                    "the snapshot ended before these tables were read: {left:?}"
                );
                info!("snapshot done");
                break;
            };
            me.take(piece).await?;
        }
    }
    let began = me.env.begin();
    within(CALL_TIMEOUT, "closing the snapshot", snapshot.close()).await?;
    let env = me.env.clone();
    bounded(settings.sink_call, "close", me.sink.close()).await?;
    env.end(cdc_core::Stage::Shut, began);
    Ok(())
}
