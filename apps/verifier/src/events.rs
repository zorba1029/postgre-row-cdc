//! Event-by-event comparison: every change the server decoded for a published table must be
//! in the sink, in the same transaction, at the same place, of the same table, with the same
//! key and values, and nothing else.
//!
//! The reference is a second replication slot with the `test_decoding` plugin, read through
//! SQL. It is created while nothing writes (`reference start`), so that it and the
//! pipeline's slot see the same transactions from then on. A comparison reads the slot up to
//! a position the sink says it is complete to, keeps what it read in the work database, and
//! only then moves the slot: a verifier that dies in between has lost nothing.
//!
//! Transactions are matched by their id and rows by their number within the transaction;
//! the order of transactions is compared separately. The reference and the pipeline share
//! the server's logical decoding: what both get wrong the same way, this comparison does not
//! see (the journal comparison does not depend on it).
use crate::decoding::{self, Catalog, Line, Table};
use crate::state::copy;
use anyhow::{bail, ensure, Context, Result};
use postgres::Client;
use std::{
    fmt,
    io::{BufRead, BufReader, Write},
    thread::sleep,
    time::{Duration, Instant},
};
use tracing::{info, warn};

/// `cdc setup source` warns about slots with this prefix that are left on the source.
pub const SLOT: &str = "verifier_reference";
const EXAMPLES: i64 = 5;

fn slot_exists(source: &mut Client) -> Result<bool> {
    Ok(source
        .query_opt(
            "SELECT 1 FROM pg_replication_slots WHERE slot_name = $1",
            &[&SLOT],
        )?
        .is_some())
}

/// Creates the reference slot and forgets every earlier reference.
pub fn start(source: &mut Client, work: &mut Client) -> Result<String> {
    ensure!(
        !slot_exists(source)?,
        "the slot {SLOT} exists: a comparison is under way, or one was interrupted \
         (`verifier reference stop` drops it)"
    );
    work.batch_execute(
        "DROP SCHEMA IF EXISTS verifier_ref CASCADE;
         CREATE SCHEMA verifier_ref;
         -- The reference holds the transactions that committed in [from_lsn, upto_lsn).
         CREATE TABLE verifier_ref.range (from_lsn pg_lsn NOT NULL, upto_lsn pg_lsn NOT NULL);
         -- ord: the place of the transaction in the order of commits. end_lsn: where its
         -- commit record ends.
         CREATE UNLOGGED TABLE verifier_ref.transactions (
           xid bigint PRIMARY KEY, ord bigint NOT NULL, end_lsn pg_lsn NOT NULL);
         CREATE UNLOGGED TABLE verifier_ref.changes (
           xid bigint NOT NULL, seq integer NOT NULL, tbl text NOT NULL, op text NOT NULL,
           key jsonb, before jsonb, after jsonb, unchanged jsonb, flags jsonb)",
    )
    .context("creating schema verifier_ref")?;
    let from: String = source
        .query_one(
            "SELECT lsn::text FROM pg_create_logical_replication_slot($1, 'test_decoding')",
            &[&SLOT],
        )
        .context("creating the reference slot")?
        .get(0);
    let stored = work.execute(
        "INSERT INTO verifier_ref.range VALUES ($1::text::pg_lsn, $1::text::pg_lsn)",
        &[&from],
    );
    if let Err(e) = stored {
        stop(source)?;
        return Err(e).context("recording where the reference starts");
    }
    Ok(from)
}

/// Drops the reference slot; a slot that is left holds back the source's WAL.
pub fn stop(source: &mut Client) -> Result<bool> {
    if !slot_exists(source)? {
        return Ok(false);
    }
    source
        .execute("SELECT pg_drop_replication_slot($1)", &[&SLOT])
        .context("dropping the reference slot")?;
    Ok(true)
}

/// The publication whose tables the pipeline collects.
/// The publication whose tables are compared: `VERIFIER_PUBLICATION`, or the lab's.
pub fn publication() -> &'static str {
    static NAME: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    NAME.get_or_init(|| {
        std::env::var("VERIFIER_PUBLICATION").unwrap_or_else(|_| "row_lab_pub".into())
    })
}

/// The published tables with how each identifies its rows, and the domains with the type
/// under each: what the lines of the reference are read with. The publication and the
/// domains are those of the source's catalog as it is now.
///
/// The catalog has no past. For a table whose schema was recorded more than once, the name
/// and the identity it had at each change from `from` on are taken from the sink's record
/// of the schemas, by the version the stored event at that place points to. This leans on
/// what the pipeline recorded; `verifier schemas` with the journal of the load checks
/// that record against what the DDL made (notes/v0.5-spec.md 3.10).
fn catalog(source: &mut Client, sink: &mut Client, from: &str) -> Result<Catalog> {
    let mut catalog = Catalog::default();
    let mut published = std::collections::HashSet::new();
    for row in source.query(
        "SELECT quote_ident(n.nspname) || '.' || quote_ident(c.relname), c.relreplident::text,
                coalesce((SELECT array_agg(a.attname::text ORDER BY k.ord)
                          FROM pg_index i
                          CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord)
                          JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
                          WHERE i.indrelid = c.oid
                            AND CASE c.relreplident WHEN 'd' THEN i.indisprimary
                                                    WHEN 'i' THEN i.indisreplident ELSE false END),
                         '{}'), c.oid
         FROM pg_publication_tables p
         JOIN pg_namespace n ON n.nspname = p.schemaname
         JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = p.tablename
         WHERE p.pubname = $1",
        &[&publication()],
    )? {
        let identity: String = row.get(1);
        published.insert(row.get::<_, u32>(3));
        catalog.tables.insert(
            row.get(0),
            Table {
                identity: identity.chars().next().context("no replica identity")?,
                key: row.get(2),
            },
        );
    }
    ensure!(
        !catalog.tables.is_empty(),
        "the publication {} has no table, or does not exist",
        publication()
    );
    for row in source.query(
        "WITH RECURSIVE base(oid, under) AS (
           SELECT oid, typbasetype FROM pg_type WHERE typtype = 'd'
           UNION ALL
           SELECT b.oid, t.typbasetype FROM base b JOIN pg_type t ON t.oid = b.under
           WHERE t.typtype = 'd')
         SELECT format_type(b.oid, NULL), format_type(b.under, NULL)
         FROM base b JOIN pg_type t ON t.oid = b.under WHERE t.typtype <> 'd'",
        &[],
    )? {
        catalog.domains.insert(row.get(0), row.get(1));
    }
    let mut versions = std::collections::HashMap::new();
    for row in sink.query(
        "SELECT relation_oid, version, quote_ident(schema_name) || '.' || quote_ident(table_name),
                replica_identity::text,
                ARRAY(SELECT c->>'name' FROM jsonb_array_elements(columns) c WHERE (c->>'key')::boolean)
         FROM public.row_schemas
         WHERE relation_oid IN (SELECT relation_oid FROM public.row_schemas GROUP BY 1 HAVING count(*) > 1)
         ORDER BY relation_oid, version DESC",
        &[],
    )? {
        let (oid, version): (u32, i32) = (row.get(0), row.get(1));
        if !published.contains(&oid) {
            continue;
        }
        let (name, identity): (String, String) = (row.get(2), row.get(3));
        let identity = identity.chars().next().context("no replica identity")?;
        let table = Table {
            identity,
            // Marked on every column when the identity is the whole row; no key then.
            key: match identity {
                'd' | 'i' => row.get(4),
                _ => vec![],
            },
        };
        // A table that was renamed is in the reference under the name it had.
        catalog.tables.entry(name.clone()).or_insert_with(|| table.clone());
        versions.insert((oid, version), (name, table));
    }
    if !versions.is_empty() {
        for row in sink.query(
            &format!(
                "SELECT xid, seq::int4, relation_oid, schema_version
                 FROM (SELECT xid, relation_oid, schema_version,
                              row_number() OVER (PARTITION BY xid ORDER BY commit_lsn, event_index) AS seq
                       FROM public.row_events WHERE commit_lsn >= '{from}' AND xid IS NOT NULL) e
                 WHERE relation_oid IN (SELECT relation_oid FROM public.row_schemas
                                        GROUP BY 1 HAVING count(*) > 1)"
            ),
            &[],
        )? {
            let (xid, seq): (i64, i32) = (row.get(0), row.get(1));
            if let Some(then) = versions.get(&(row.get(2), row.get(3))) {
                catalog.then.insert((xid as u32, seq), then.clone());
            }
        }
    }
    Ok(catalog)
}

/// COPY's text format, one field.
fn escape(text: &str, out: &mut String) {
    for c in text.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            c => out.push(c),
        }
    }
}

fn unescape(field: &str) -> String {
    let mut out = String::with_capacity(field.len());
    let mut chars = field.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('t') => out.push('\t'),
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            Some('b') => out.push('\u{8}'),
            Some('f') => out.push('\u{c}'),
            Some('v') => out.push('\u{b}'),
            Some(other) => out.push(other),
            None => out.push('\\'),
        }
    }
    out
}

/// Reads the slot up to `upto` without consuming it and appends what it holds for the
/// published tables to the reference. Returns the number of transactions and changes added.
fn load(
    source: &mut Client,
    sink: &mut Client,
    work: &mut Client,
    upto: &str,
) -> Result<(u64, u64)> {
    ensure!(
        upto.chars().all(|c| c.is_ascii_hexdigit() || c == '/'),
        "not a position: {upto}"
    );
    let from: String = work
        .query_one("SELECT upto_lsn::text FROM verifier_ref.range", &[])?
        .get(0);
    let mut ord: i64 = work
        .query_one(
            "SELECT coalesce(max(ord), 0) FROM verifier_ref.transactions",
            &[],
        )?
        .get(0);
    // The plugin prints values as the session that reads the slot is set; these are the
    // settings the pipeline's replication session has.
    source
        .batch_execute(
            "SET datestyle = 'ISO'; SET intervalstyle = 'postgres'; SET extra_float_digits = 3;
             SET timezone = 'UTC'; SET bytea_output = 'hex'",
        )
        .context("setting how the reference prints values")?;
    let catalog = catalog(source, sink, &from)?;
    let mut tx = work.transaction()?;
    let reader = source
        .copy_out(&format!(
            "COPY (SELECT lsn::text || ' ' || data FROM pg_logical_slot_peek_changes('{SLOT}', \
             '{upto}', NULL, 'include-xids', '1')) TO STDOUT"
        ))
        .context("reading the reference slot")?;
    let mut writer =
        tx.copy_in("COPY verifier_ref.changes (xid, seq, tbl, op, key, before, after, unchanged, flags) FROM STDIN")?;
    // (transaction id, changes of published tables so far) of the transaction being read.
    let mut open: Option<(u32, i32)> = None;
    let mut transactions = String::new();
    let (mut count, mut changes) = (0u64, 0u64);
    let mut row = String::new();
    for data in BufReader::new(reader).lines() {
        let data = unescape(&data?);
        // The position of a COMMIT is the end of the commit record.
        let (lsn, data) = data.split_once(' ').context("a line without a position")?;
        // The place the next change of a published table has in its transaction.
        let at = open.map(|(xid, seq)| (xid, seq + 1));
        match decoding::line_at(data, &catalog, at).with_context(|| format!("line {data:.200}"))? {
            Line::Begin(xid) => {
                ensure!(open.is_none(), "BEGIN {xid} inside a transaction");
                open = Some((xid, 0));
            }
            Line::Commit(xid) => {
                let (began, seq) = open.take().context("COMMIT without BEGIN")?;
                ensure!(began == xid, "COMMIT {xid} ends transaction {began}");
                // pgoutput sends nothing for a transaction that touched no published table.
                if seq > 0 {
                    ord += 1;
                    count += 1;
                    transactions.push_str(&format!("{xid}\t{ord}\t{lsn}\n"));
                }
            }
            Line::Changes(found) => {
                let (xid, seq) = open.as_mut().context("a change outside a transaction")?;
                for change in found {
                    *seq += 1;
                    changes += 1;
                    row.clear();
                    row.push_str(&format!("{xid}\t{seq}\t"));
                    escape(&change.table, &mut row);
                    row.push('\t');
                    row.push_str(&change.op);
                    for side in [
                        change.key,
                        change.before,
                        change.after,
                        change.unchanged,
                        change.flags,
                    ] {
                        row.push('\t');
                        match side {
                            Some(value) => escape(&value.to_string(), &mut row),
                            None => row.push_str("\\N"),
                        }
                    }
                    row.push('\n');
                    writer.write_all(row.as_bytes())?;
                }
            }
            Line::Other => {}
        }
    }
    ensure!(open.is_none(), "the reference ends inside a transaction");
    writer.finish().context("storing the reference")?;
    let mut writer = tx.copy_in("COPY verifier_ref.transactions (xid, ord, end_lsn) FROM STDIN")?;
    writer.write_all(transactions.as_bytes())?;
    writer.finish()?;
    tx.execute(
        "UPDATE verifier_ref.range SET upto_lsn = $1::text::pg_lsn",
        &[&upto],
    )?;
    tx.commit()?;
    Ok((count, changes))
}

/// Moves the slot to `upto` if it is behind: what lies before is in the work database.
fn advance(source: &mut Client, upto: &str) -> Result<()> {
    let behind: bool = source
        .query_one(
            "SELECT confirmed_flush_lsn < $2::text::pg_lsn FROM pg_replication_slots WHERE slot_name = $1",
            &[&SLOT, &upto],
        )?
        .get(0);
    if behind {
        source
            .execute(
                "SELECT pg_replication_slot_advance($1, $2::text::pg_lsn)",
                &[&SLOT, &upto],
            )
            .context("moving the reference slot")?;
    }
    Ok(())
}

pub struct Outcome {
    from: String,
    upto: String,
    reference_transactions: i64,
    reference_events: i64,
    sink_transactions: i64,
    sink_events: i64,
    /// Decoded by the server, not in the sink.
    missing: i64,
    /// In the sink, not decoded by the server.
    extra: i64,
    /// At the same place of the same transaction, with another operation or other values.
    different: i64,
    /// Transactions both have, at different places in the order of commits.
    misordered: i64,
    /// Decoded by the server and rightly not in the sink: committed between the request for
    /// the snapshot of their table and the snapshot. Not a difference; one of them in the
    /// sink is `extra`.
    before_snapshot: i64,
    examples: Vec<String>,
}

impl Outcome {
    pub fn matches(&self) -> bool {
        self.missing == 0 && self.extra == 0 && self.different == 0 && self.misordered == 0
    }
}

impl fmt::Display for Outcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "events from={} upto={} reference_transactions={} reference_events={} \
             sink_transactions={} sink_events={} missing={} extra={} different={} misordered={} \
             before_snapshot={}",
            self.from,
            self.upto,
            self.reference_transactions,
            self.reference_events,
            self.sink_transactions,
            self.sink_events,
            self.missing,
            self.extra,
            self.different,
            self.misordered,
            self.before_snapshot
        )?;
        for example in &self.examples {
            writeln!(f, "{example}")?;
        }
        Ok(())
    }
}

/// `(position, whether it has reached target)` of the sink.
pub fn position(sink: &mut Client, target: &str) -> Result<(String, bool)> {
    sink::position(sink, target)
}

/// The sink as the comparison needs it: its events with their key and transaction id, and
/// the position up to which it is complete. A sink of another kind gets its own two queries.
mod sink {
    use super::*;

    /// `(position, whether it has reached target)`
    pub fn position(sink: &mut Client, target: &str) -> Result<(String, bool)> {
        let row = sink
            .query_opt(
                "SELECT end_lsn::text, end_lsn >= $1::text::pg_lsn FROM public.row_checkpoint",
                &[&target],
            )?
            .context("the sink has no checkpoint")?;
        Ok((row.get(0), row.get(1)))
    }

    pub fn events(from: &str, upto: &str) -> String {
        // The table of an event is in the schema version it points to; an event that
        // points to none is not found here and shows as missing.
        format!(
            "SELECT e.xid, row_number() OVER (PARTITION BY e.xid ORDER BY e.commit_lsn, e.event_index),
                    e.commit_lsn, quote_ident(s.schema_name) || '.' || quote_ident(s.table_name),
                    e.event->>'op', nullif(e.event->'key', 'null'), nullif(e.event->'before', 'null'),
                    nullif(e.event->'after', 'null'), e.event->'unchanged',
                    CASE WHEN e.event->>'op' = 'TRUNCATE'
                         THEN CASE WHEN e.event->>'flags' = 'unknown' THEN to_jsonb('unknown'::text) ELSE jsonb_build_object('cascade', e.event->'cascade',
                                                 'restart_identity', e.event->'restart_identity') END END
             FROM public.row_events e
             JOIN public.row_schemas s ON s.relation_oid = e.relation_oid AND s.version = e.schema_version
             WHERE e.commit_lsn >= '{from}' AND e.commit_lsn < '{upto}'
               AND e.event->>'op' NOT IN ('READ', 'SNAPSHOT_BEGIN', 'SNAPSHOT_END')"
        )
    }

    /// The tables that had a snapshot, and where the last one was made.
    pub const SNAPSHOTS: &str =
        "SELECT quote_ident(schema_name) || '.' || quote_ident(table_name), snapshot_lsn,
                coalesce(requested_lsn, '0/0')
         FROM public.row_snapshots WHERE state = 'done'";
}

const COMPARE: &str = "
-- A change that committed between the request for the last snapshot of its table and that
-- snapshot is in the rows of the snapshot, and the pipeline must leave it out. What
-- committed before the request was stored before it and must be there. Both positions lie
-- between WAL records, and the reference has the end of a commit record where the pipeline
-- compares its beginning: 'ends after the request, and at or before the snapshot'.
CREATE UNLOGGED TABLE verifier_ref.left_out AS
SELECT r.xid, r.tbl, count(*) AS changes FROM verifier_ref.changes r
JOIN verifier_ref.transactions t USING (xid)
JOIN verifier_ref.snapshots p ON p.tbl = r.tbl AND t.end_lsn > p.requested_lsn AND t.end_lsn <= p.from_lsn
GROUP BY r.xid, r.tbl;
-- What the sink must hold, with the places the changes then have in their transactions.
CREATE UNLOGGED TABLE verifier_ref.expected AS
SELECT r.xid, row_number() OVER (PARTITION BY r.xid ORDER BY r.seq)::integer AS seq,
       r.tbl, r.op, r.key, r.before, r.after, r.unchanged, r.flags
FROM verifier_ref.changes r
WHERE NOT EXISTS (SELECT FROM verifier_ref.left_out l WHERE l.xid = r.xid AND l.tbl = r.tbl);
CREATE UNLOGGED TABLE verifier_ref.differences AS
SELECT CASE WHEN s.xid IS NULL THEN 'missing' WHEN r.xid IS NULL THEN 'extra' ELSE 'different' END AS kind,
       coalesce(r.xid, s.xid) AS xid, coalesce(r.seq, s.seq) AS seq,
       concat_ws(' ', r.tbl, r.op, 'key=' || r.key::text, 'before=' || r.before::text,
                 'after=' || r.after::text, 'unchanged=' || r.unchanged::text, r.flags::text) AS reference,
       concat_ws(' ', s.tbl, s.op, 'key=' || s.key::text, 'before=' || s.before::text,
                 'after=' || s.after::text, 'unchanged=' || s.unchanged::text, s.flags::text) AS sink
FROM verifier_ref.expected r FULL JOIN verifier_ref.sink s ON r.xid = s.xid AND r.seq = s.seq
WHERE r.xid IS NULL OR s.xid IS NULL OR r.tbl IS DISTINCT FROM s.tbl OR r.op IS DISTINCT FROM s.op
   OR r.key IS DISTINCT FROM s.key
   -- The plugin leaves the NULL columns out of an old row; a column that is absent there
   -- and NULL in the sink is the same value.
   OR jsonb_strip_nulls(r.before) IS DISTINCT FROM jsonb_strip_nulls(s.before)
   OR r.after IS DISTINCT FROM s.after
   OR r.unchanged IS DISTINCT FROM s.unchanged OR (r.flags IS DISTINCT FROM s.flags
       -- The Debezium format has no place for the options of a TRUNCATE.
       AND s.flags IS DISTINCT FROM to_jsonb('unknown'::text));
-- Among the transactions both have: the place in the order of commits.
CREATE UNLOGGED TABLE verifier_ref.misordered AS
SELECT xid, reference_place, sink_place FROM (
  SELECT r.xid, row_number() OVER (ORDER BY r.ord) AS reference_place,
         row_number() OVER (ORDER BY s.commit_lsn) AS sink_place
  FROM verifier_ref.transactions r
  JOIN (SELECT xid, min(commit_lsn) AS commit_lsn FROM verifier_ref.sink GROUP BY xid) s USING (xid)) placed
WHERE reference_place <> sink_place";

fn compare(
    source: &mut Client,
    sink: &mut Client,
    work: &mut Client,
    wait: Duration,
) -> Result<Outcome> {
    ensure!(
        slot_exists(source)?,
        "no reference: run `verifier reference start` before the changes to compare"
    );
    let range = work
        .query_one(
            "SELECT from_lsn::text, upto_lsn::text FROM verifier_ref.range",
            &[],
        )
        .context("the work database has no reference; run `verifier reference start`")?;
    let (from, loaded): (String, String) = (range.get(0), range.get(1));
    // The slot may be behind what is stored if an earlier comparison died before moving it.
    advance(source, &loaded)?;

    // Up to where: the end of the source's WAL now, once the sink says it is complete to
    // there. Writes are expected to have stopped.
    let target: String = source
        .query_one("SELECT pg_current_wal_lsn()::text", &[])?
        .get(0);
    let started = Instant::now();
    let upto = loop {
        let (position, reached) = sink::position(sink, &target)?;
        if reached {
            break target;
        }
        if wait.is_zero() {
            warn!(%position, %target, "the sink is not at the end of the source's WAL; comparing up to its position");
            let (_, reaches_start) = sink::position(sink, &from)?;
            ensure!(
                reaches_start,
                "the sink ({position}) is before the start of the reference ({from})"
            );
            break position;
        }
        if started.elapsed() >= wait {
            bail!(
                "the sink is complete up to {position}, the source's WAL ends at {target}: \
                 the pipeline has not caught up within {} s",
                wait.as_secs()
            );
        }
        sleep(Duration::from_millis(500));
    };
    let behind: bool = work
        .query_one(
            "SELECT upto_lsn < $1::text::pg_lsn FROM verifier_ref.range",
            &[&upto],
        )?
        .get(0);
    if behind {
        let (transactions, changes) = load(source, sink, work, &upto)?;
        info!(transactions, changes, %upto, "reference read");
        advance(source, &upto)?;
    }
    let upto: String = work
        .query_one("SELECT upto_lsn::text FROM verifier_ref.range", &[])?
        .get(0);

    work.batch_execute(
        "DROP TABLE IF EXISTS verifier_ref.sink, verifier_ref.differences, verifier_ref.misordered,
           verifier_ref.snapshots, verifier_ref.left_out, verifier_ref.expected;
         CREATE UNLOGGED TABLE verifier_ref.sink (
           xid bigint NOT NULL, seq integer NOT NULL, commit_lsn pg_lsn NOT NULL, tbl text NOT NULL,
           op text NOT NULL, key jsonb, before jsonb, after jsonb, unchanged jsonb, flags jsonb);
         CREATE UNLOGGED TABLE verifier_ref.snapshots (
           tbl text NOT NULL, from_lsn pg_lsn NOT NULL, requested_lsn pg_lsn NOT NULL)",
    )?;
    copy(sink, &sink::events(&from, &upto), work, "verifier_ref.sink")?;
    // A sink from before there were snapshots, or the copy of a Kafka sink, has no record.
    let recorded: bool = sink
        .query_one(
            "SELECT to_regclass('public.row_snapshots') IS NOT NULL",
            &[],
        )?
        .get(0);
    if recorded {
        copy(sink, sink::SNAPSHOTS, work, "verifier_ref.snapshots")?;
    }
    work.batch_execute(COMPARE).context("comparing")?;

    let counts = work.query_one(
        "SELECT (SELECT count(*) FROM verifier_ref.transactions),
                (SELECT count(*) FROM verifier_ref.changes),
                (SELECT count(DISTINCT xid) FROM verifier_ref.sink),
                (SELECT count(*) FROM verifier_ref.sink),
                (SELECT count(*) FROM verifier_ref.differences WHERE kind = 'missing'),
                (SELECT count(*) FROM verifier_ref.differences WHERE kind = 'extra'),
                (SELECT count(*) FROM verifier_ref.differences WHERE kind = 'different'),
                (SELECT count(*) FROM verifier_ref.misordered),
                (SELECT coalesce(sum(changes), 0)::bigint FROM verifier_ref.left_out)",
        &[],
    )?;
    let mut examples = vec![];
    for row in work.query(
        "SELECT format('%s xid=%s seq=%s reference=%s sink=%s', kind, xid, seq,
                       coalesce(left(nullif(reference, ''), 300), '-'),
                       coalesce(left(nullif(sink, ''), 300), '-'))
         FROM (SELECT *, row_number() OVER (PARTITION BY kind ORDER BY xid, seq) AS n
               FROM verifier_ref.differences) d
         WHERE n <= $1 ORDER BY kind, n",
        &[&EXAMPLES],
    )? {
        examples.push(row.get(0));
    }
    for row in work.query(
        "SELECT format('misordered xid=%s reference_place=%s sink_place=%s', xid, reference_place, sink_place)
         FROM verifier_ref.misordered ORDER BY reference_place LIMIT $1",
        &[&EXAMPLES],
    )? {
        examples.push(row.get(0));
    }
    Ok(Outcome {
        from,
        upto,
        reference_transactions: counts.get(0),
        reference_events: counts.get(1),
        sink_transactions: counts.get(2),
        sink_events: counts.get(3),
        missing: counts.get(4),
        extra: counts.get(5),
        different: counts.get(6),
        misordered: counts.get(7),
        before_snapshot: counts.get(8),
        examples,
    })
}

/// Compares, then drops the reference slot unless `keep`: also when the comparison failed,
/// because a slot nobody reads keeps the source's WAL for ever.
pub fn run(
    source: &mut Client,
    sink: &mut Client,
    work: &mut Client,
    wait: Duration,
    keep: bool,
) -> Result<Outcome> {
    let outcome = compare(source, sink, work, wait);
    if !keep {
        match stop(source) {
            Ok(_) => {}
            Err(e) if outcome.is_ok() => return Err(e),
            Err(e) => warn!(error = %format_args!("{e:#}"), "the reference slot was not dropped"),
        }
    }
    outcome
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn copy_fields_survive_the_round_trip() {
        for text in ["plain", "tab\there", "line\nbreak\r", "back\\slash \\N", ""] {
            let mut escaped = String::new();
            escape(text, &mut escaped);
            assert!(!escaped.contains(['\t', '\n', '\r']));
            assert_eq!(unescape(&escaped), text);
        }
    }

    #[test]
    fn the_outcome_names_every_kind_of_difference() {
        let mut outcome = Outcome {
            from: "0/10".into(),
            upto: "0/20".into(),
            reference_transactions: 1,
            reference_events: 2,
            sink_transactions: 1,
            sink_events: 2,
            missing: 0,
            extra: 0,
            different: 0,
            misordered: 0,
            before_snapshot: 3,
            examples: vec![],
        };
        assert!(outcome.matches());
        assert_eq!(
            outcome.to_string(),
            "events from=0/10 upto=0/20 reference_transactions=1 reference_events=2 \
             sink_transactions=1 sink_events=2 missing=0 extra=0 different=0 misordered=0 \
             before_snapshot=3\n"
        );
        for field in 0..4 {
            let mut one = Outcome {
                examples: vec![],
                from: outcome.from.clone(),
                upto: outcome.upto.clone(),
                ..outcome
            };
            match field {
                0 => one.missing = 1,
                1 => one.extra = 1,
                2 => one.different = 1,
                _ => one.misordered = 1,
            }
            assert!(!one.matches());
        }
        outcome.misordered = 1;
        assert!(!outcome.matches());
    }
}
