//! Checks the snapshots of the tables as the sink holds them (notes/v0.7-spec.md 4), by
//! reading the sink only.
//!
//! A snapshot of a table is `SNAPSHOT_BEGIN`, a `READ` for each row, `SNAPSHOT_END`, all at
//! the position before the one the snapshot was made at (`S - 1`) and numbered from 2^32 in
//! the order they were written. The record of snapshots (`row_snapshots`) says how far each
//! table is; once it is done, the changes of the table that committed at `S` or later are
//! delivered and the earlier ones are not: they are in the snapshot. Read in the order of
//! their keys, the events then give every row first as it was at `S` and afterwards what
//! happened to it.
//!
//! - `unpaired`: the markers of a table are out of order: an end without a beginning, or at
//!   another position than its beginning. A beginning that is followed by another beginning
//!   is a snapshot that was given up, and is no fault.
//! - `mismatch`: the record of a table does not say what its events say.
//! - `stray`: a `READ` that is not between the markers of a snapshot of its table, an
//!   event whose number is in the range of the other kind, or an event of a snapshot that
//!   names a source transaction.
//! - `repeated`: a row that the last snapshot of its table delivered more than once, by its
//!   key. Tables without a key (identity FULL or NOTHING, or DEFAULT without a primary
//!   key) are left out: two of their rows may be equal.
//! - `early`: a change of a table that committed before the position its snapshot was made
//!   at.
//! - `gaps`: numbers missing among the events of the snapshots made at one position.
use anyhow::{Context, Result};
use postgres::Client;
use std::{collections::BTreeMap, fmt};

const EXAMPLES: i64 = 5;
/// The first number of an event of a snapshot.
const FIRST: i64 = 1 << 32;

const SNAPSHOT_OPS: &str = "('READ', 'SNAPSHOT_BEGIN', 'SNAPSHOT_END')";

pub struct Outcome {
    /// Tables with a record.
    tables: usize,
    /// Of them, tables whose snapshot is done.
    done: usize,
    reads: i64,
    unpaired: i64,
    mismatch: i64,
    stray: i64,
    repeated: i64,
    early: i64,
    gaps: i64,
    examples: Vec<(&'static str, String)>,
}

impl Outcome {
    pub fn matches(&self) -> bool {
        self.unpaired + self.mismatch + self.stray + self.repeated + self.early + self.gaps == 0
    }
}

impl fmt::Display for Outcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "snapshot tables={} done={} reads={} unpaired={} mismatch={} stray={} repeated={} early={} gaps={}",
            self.tables,
            self.done,
            self.reads,
            self.unpaired,
            self.mismatch,
            self.stray,
            self.repeated,
            self.early,
            self.gaps
        )?;
        for (kind, what) in &self.examples {
            writeln!(f, "{kind} {what}")?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct Marker {
    begin: bool,
    /// The position of the event, as a number.
    lsn: i64,
    index: i64,
}

#[derive(Debug, Clone, PartialEq)]
struct Record {
    state: String,
    /// The position the snapshot was made at.
    at: Option<i64>,
    next_index: Option<i64>,
}

#[derive(Debug, PartialEq)]
enum Fault {
    Unpaired(String),
    Mismatch(String),
}

/// What the markers of one table, in the order of their keys, and its record have wrong.
fn judge(markers: &[Marker], record: Option<&Record>) -> Vec<Fault> {
    let mut faults = vec![];
    // The beginning that has no end yet, and the last snapshot that has both.
    let mut open: Option<Marker> = None;
    let mut complete: Option<(Marker, Marker)> = None;
    for marker in markers {
        match (marker.begin, open) {
            (true, _) => open = Some(*marker),
            (false, None) => faults.push(Fault::Unpaired(format!(
                "SNAPSHOT_END without a beginning index={}",
                marker.index
            ))),
            (false, Some(begin)) => {
                if begin.lsn != marker.lsn {
                    faults.push(Fault::Unpaired(format!(
                        "SNAPSHOT_END at another position than its beginning index={}",
                        marker.index
                    )));
                }
                complete = Some((begin, *marker));
                open = None;
            }
        }
    }
    let Some(record) = record else {
        if !markers.is_empty() {
            faults.push(Fault::Mismatch(
                "events of a snapshot, and no record".into(),
            ));
        }
        return faults;
    };
    let mut mismatch = |what: String| faults.push(Fault::Mismatch(what));
    match (record.state.as_str(), record.at, record.next_index) {
        // Asked for, perhaps again: the numbers of the snapshot it had are kept.
        ("pending", None, None) | ("pending", Some(_), Some(_)) => {}
        // Asked for and given up, with whatever was read by then.
        ("withdrawn", None, None) | ("withdrawn", Some(_), Some(_)) => {}
        ("copying", Some(at), Some(next)) => match open {
            Some(begin) if begin.lsn == at - 1 => {
                if next <= begin.index {
                    mismatch(format!(
                        "next_index={next} is not after SNAPSHOT_BEGIN index={}",
                        begin.index
                    ));
                }
            }
            Some(_) => {
                mismatch("state=copying, the last SNAPSHOT_BEGIN is at another position".into())
            }
            None => mismatch("state=copying without a SNAPSHOT_BEGIN that has no end".into()),
        },
        ("done", Some(from), Some(next)) => match (open, complete) {
            (Some(_), _) => {
                mismatch("state=done, and a SNAPSHOT_BEGIN without an end follows".into())
            }
            (None, None) => mismatch("state=done without the markers of a snapshot".into()),
            (None, Some((begin, end))) => {
                if begin.lsn != from - 1 {
                    mismatch("state=done, the last snapshot is at another position".into());
                } else if next != end.index + 1 {
                    mismatch(format!(
                        "next_index={next} does not follow SNAPSHOT_END index={}",
                        end.index
                    ));
                }
            }
        },
        (state, _, _) => mismatch(format!("a record that cannot be read: state={state}")),
    }
    faults
}

/// Rows `(what, how many in all)` of a query that lists at most [`EXAMPLES`] faults.
fn listed(sink: &mut Client, kind: &'static str, sql: &str, outcome: &mut Outcome) -> Result<i64> {
    let rows = sink
        .query(sql, &[&EXAMPLES])
        .with_context(|| format!("looking for `{kind}`"))?;
    let total = rows.first().map_or(0, |row| row.get::<_, i64>(1));
    for row in rows {
        outcome.examples.push((kind, row.get(0)));
    }
    Ok(total)
}

pub fn run(sink: &mut Client) -> Result<Outcome> {
    // Everything is read as of one moment.
    let mut tx = sink
        .build_transaction()
        .isolation_level(postgres::IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()?;
    let mut names: BTreeMap<u32, String> = BTreeMap::new();
    let mut records: BTreeMap<u32, Record> = BTreeMap::new();
    for row in tx
        .query(
            "SELECT relation_oid, schema_name || '.' || table_name, state,
                    (snapshot_lsn - '0/0'::pg_lsn)::int8, next_index
             FROM public.row_snapshots",
            &[],
        )
        .context("reading the record of snapshots (row_snapshots)")?
    {
        names.insert(row.get(0), row.get(1));
        records.insert(
            row.get(0),
            Record {
                state: row.get(2),
                at: row.get(3),
                next_index: row.get(4),
            },
        );
    }
    let mut markers: BTreeMap<u32, Vec<Marker>> = BTreeMap::new();
    for row in tx.query(
        "SELECT relation_oid, event->>'op' = 'SNAPSHOT_BEGIN',
                (commit_lsn - '0/0'::pg_lsn)::int8, event_index
         FROM public.row_events WHERE event->>'op' IN ('SNAPSHOT_BEGIN', 'SNAPSHOT_END')
         ORDER BY relation_oid, commit_lsn, event_index",
        &[],
    )? {
        markers.entry(row.get(0)).or_default().push(Marker {
            begin: row.get(1),
            lsn: row.get(2),
            index: row.get(3),
        });
    }
    let mut outcome = Outcome {
        tables: records.len(),
        done: records.values().filter(|r| r.state == "done").count(),
        reads: tx
            .query_one(
                "SELECT count(*) FROM public.row_events WHERE event->>'op' = 'READ'",
                &[],
            )?
            .get(0),
        unpaired: 0,
        mismatch: 0,
        stray: 0,
        repeated: 0,
        early: 0,
        gaps: 0,
        examples: vec![],
    };
    let mut oids: Vec<u32> = records.keys().chain(markers.keys()).copied().collect();
    oids.sort_unstable();
    oids.dedup();
    for oid in oids {
        let name = names
            .get(&oid)
            .cloned()
            .unwrap_or_else(|| format!("oid:{oid}"));
        let none = vec![];
        for fault in judge(markers.get(&oid).unwrap_or(&none), records.get(&oid)) {
            let (kind, count, what) = match fault {
                Fault::Unpaired(what) => ("unpaired", &mut outcome.unpaired, what),
                Fault::Mismatch(what) => ("mismatch", &mut outcome.mismatch, what),
            };
            *count += 1;
            if *count <= EXAMPLES {
                outcome
                    .examples
                    .push((kind, format!("table={name} {what}")));
            }
        }
    }
    drop(tx);

    // The name of a table as its record or its newest schema version has it.
    let named = "WITH names AS (
           SELECT DISTINCT ON (relation_oid) relation_oid, schema_name || '.' || table_name AS name
           FROM public.row_schemas ORDER BY relation_oid, version DESC)";
    let place = "'table=' || coalesce(n.name, 'oid:' || r.relation_oid::text) ||
                 ' commit=' || r.commit_lsn::text || ' index=' || r.event_index::text";
    outcome.stray = listed(
        sink,
        "stray",
        &format!(
            "{named}, m AS MATERIALIZED (
               SELECT relation_oid, commit_lsn, event_index, event->>'op' AS op
               FROM public.row_events WHERE event->>'op' IN ('SNAPSHOT_BEGIN', 'SNAPSHOT_END'))
             SELECT {place} || ' a READ outside the markers of a snapshot', count(*) OVER ()
             FROM public.row_events r
             LEFT JOIN names n ON n.relation_oid = r.relation_oid
             LEFT JOIN LATERAL (
               SELECT m.op, m.commit_lsn FROM m
               WHERE m.relation_oid = r.relation_oid
                 AND (m.commit_lsn, m.event_index) < (r.commit_lsn, r.event_index)
               ORDER BY m.commit_lsn DESC, m.event_index DESC LIMIT 1) p ON true
             WHERE r.event->>'op' = 'READ'
               AND (p.op IS DISTINCT FROM 'SNAPSHOT_BEGIN' OR p.commit_lsn <> r.commit_lsn)
             ORDER BY r.relation_oid, r.commit_lsn, r.event_index LIMIT $1"
        ),
        &mut outcome,
    )?;
    outcome.stray += listed(
        sink,
        "stray",
        &format!(
            "{named}
             SELECT {place} || ' op=' || (r.event->>'op') || ' with the number of the other kind',
                    count(*) OVER ()
             FROM public.row_events r LEFT JOIN names n ON n.relation_oid = r.relation_oid
             WHERE (r.event->>'op' IN {SNAPSHOT_OPS}) <> (r.event_index >= {FIRST})
                OR (r.event->>'op' IN {SNAPSHOT_OPS} AND r.xid IS NOT NULL)
             ORDER BY r.relation_oid, r.commit_lsn, r.event_index LIMIT $1"
        ),
        &mut outcome,
    )?;
    outcome.repeated = listed(
        sink,
        "repeated",
        &format!(
            "{named}, last AS (
               SELECT DISTINCT ON (relation_oid) relation_oid, commit_lsn, event_index
               FROM public.row_events WHERE event->>'op' = 'SNAPSHOT_BEGIN'
               ORDER BY relation_oid, commit_lsn DESC, event_index DESC)
             SELECT 'table=' || coalesce(n.name, 'oid:' || r.relation_oid::text) || ' key=' ||
                    left((r.event->'key')::text, 200) || ' times=' || count(*)::text, count(*) OVER ()
             FROM public.row_events r
             JOIN last l ON l.relation_oid = r.relation_oid AND l.commit_lsn = r.commit_lsn
                        AND l.event_index < r.event_index
             JOIN public.row_schemas s ON s.relation_oid = r.relation_oid AND s.version = r.schema_version
                        AND s.replica_identity IN ('d', 'i')
             LEFT JOIN names n ON n.relation_oid = r.relation_oid
             WHERE r.event->>'op' = 'READ' AND r.event->'key' <> 'null'
             GROUP BY r.relation_oid, n.name, r.event->'key' HAVING count(*) > 1
             ORDER BY r.relation_oid, (r.event->'key')::text LIMIT $1"
        ),
        &mut outcome,
    )?;
    outcome.early = listed(
        sink,
        "early",
        &format!(
            "{named}
             SELECT {place} || ' op=' || (r.event->>'op') || ' before the snapshot of ' || t.snapshot_lsn::text,
                    count(*) OVER ()
             FROM public.row_events r
             JOIN public.row_snapshots t ON t.relation_oid = r.relation_oid AND t.state = 'done'
             LEFT JOIN names n ON n.relation_oid = r.relation_oid
             -- What the sink held when the snapshot was asked for stays; from there to
             -- the snapshot the changes are in its rows. A sink from before tables could
             -- be asked for again has no requested_lsn.
             WHERE r.event->>'op' NOT IN {SNAPSHOT_OPS} AND r.commit_lsn < t.snapshot_lsn
               AND r.commit_lsn >= coalesce(t.requested_lsn, '0/0')
             ORDER BY r.relation_oid, r.commit_lsn, r.event_index LIMIT $1"
        ),
        &mut outcome,
    )?;
    outcome.gaps = listed(
        sink,
        "gaps",
        &format!(
            "SELECT 'commit=' || commit_lsn::text || ' events=' || count(*)::text || ' first=' ||
                    min(event_index)::text || ' last=' || max(event_index)::text,
                    (sum(max(event_index) - {FIRST} + 1 - count(*)) OVER ())::int8
             FROM public.row_events WHERE event_index >= {FIRST}
             GROUP BY commit_lsn HAVING max(event_index) - {FIRST} + 1 <> count(*)
             ORDER BY commit_lsn LIMIT $1"
        ),
        &mut outcome,
    )?;
    Ok(outcome)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn begin(lsn: i64, index: i64) -> Marker {
        Marker {
            begin: true,
            lsn,
            index,
        }
    }

    fn end(lsn: i64, index: i64) -> Marker {
        Marker {
            begin: false,
            lsn,
            index,
        }
    }

    fn record(state: &str, at: Option<i64>, next_index: Option<i64>) -> Record {
        Record {
            state: state.into(),
            at,
            next_index,
        }
    }

    #[test]
    fn a_snapshot_that_is_done_has_both_markers_and_the_next_number() {
        let markers = [begin(99, FIRST), end(99, FIRST + 5)];
        let done = record("done", Some(100), Some(FIRST + 6));
        assert_eq!(judge(&markers, Some(&done)), vec![]);
        // A snapshot that was given up before it.
        let markers = [begin(50, FIRST), begin(99, FIRST), end(99, FIRST + 5)];
        assert_eq!(judge(&markers, Some(&done)), vec![]);
        let kinds = |markers: &[Marker], record: &Record| {
            judge(markers, Some(record))
                .iter()
                .map(|fault| matches!(fault, Fault::Unpaired(_)))
                .collect::<Vec<_>>()
        };
        // Another position, another next number, no end, nothing at all.
        assert_eq!(
            kinds(&markers, &record("done", Some(101), Some(FIRST + 6))),
            [false]
        );
        assert_eq!(
            kinds(&markers, &record("done", Some(100), Some(FIRST + 9))),
            [false]
        );
        assert_eq!(kinds(&[begin(99, FIRST)], &done), [false]);
        assert_eq!(kinds(&[], &done), [false]);
    }

    #[test]
    fn markers_out_of_order() {
        let done = record("done", Some(100), Some(FIRST + 2));
        let unpaired = |markers: &[Marker]| {
            judge(markers, Some(&done))
                .iter()
                .filter(|fault| matches!(fault, Fault::Unpaired(_)))
                .count()
        };
        assert_eq!(unpaired(&[end(99, FIRST)]), 1);
        assert_eq!(
            unpaired(&[begin(99, FIRST), end(99, FIRST + 1), end(99, FIRST + 2)]),
            1
        );
        assert_eq!(unpaired(&[begin(98, FIRST), end(99, FIRST + 1)]), 1);
        assert_eq!(unpaired(&[begin(99, FIRST), end(99, FIRST + 1)]), 0);
    }

    #[test]
    fn a_snapshot_under_way_and_one_that_is_asked_for() {
        let copying = record("copying", Some(100), Some(FIRST + 3));
        assert_eq!(judge(&[begin(99, FIRST)], Some(&copying)), vec![]);
        assert_eq!(
            judge(&[begin(99, FIRST), end(99, FIRST + 2)], Some(&copying)).len(),
            1
        );
        assert_eq!(judge(&[begin(98, FIRST)], Some(&copying)).len(), 1);
        assert_eq!(judge(&[], Some(&copying)).len(), 1);
        let pending = record("pending", None, None);
        assert_eq!(judge(&[], Some(&pending)), vec![]);
        assert_eq!(judge(&[begin(99, FIRST)], Some(&pending)), vec![]);
        // Events of a snapshot of a table that has no record, and a table that has neither.
        assert_eq!(judge(&[begin(99, FIRST)], None).len(), 1);
        assert_eq!(judge(&[], None), vec![]);
        assert_eq!(judge(&[], Some(&record("done", None, None))).len(), 1);
    }
}
