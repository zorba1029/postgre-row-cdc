//! Final-state comparison: every published table rebuilt from the stored events must equal
//! the source table. Assumes that writes have stopped and that the pipeline has caught up.
//! A row that is older than the replication slot must be in a snapshot of its table.
//!
//! PostgreSQL does the work. The source rows and the events are copied into the work
//! database, the events are turned back into rows of the source's column types there, and
//! the two tables are compared by key. Nothing is held in this program's memory.
//!
//! How a table is rebuilt (notes/v0.5-spec.md 3.10):
//!
//! - An event touches the key of the row before the change, which is gone afterwards, and
//!   then the key of the row after it, which exists afterwards. The last touch of a key
//!   decides whether the row exists. This also holds when an UPDATE changes the key.
//! - The row is the new row of that last event. If the server left values out of it (values
//!   stored out of line that the UPDATE did not change, in a table whose identity is not
//!   FULL), they are what the row had before: the event that touched the row before, under
//!   the key it had then, and so on back to an event that has them.
//! - A TRUNCATE ends everything before it.
//! - So does the beginning of a snapshot (`SNAPSHOT_BEGIN`): the rows read after it
//!   (`READ`) are the table as it was then, and count as rows that were inserted. Only the
//!   last snapshot of a table is used; one that was given up and begun again left rows
//!   that are read again (notes/v0.7-spec.md 3.9).
//! - A table without a key is a multiset of the rows that were inserted.
use anyhow::{bail, ensure, Context, Result};
use postgres::{Client, GenericClient};
use std::{fmt, io, thread::sleep, time::Duration};
use tracing::{info, warn};

use crate::events::publication;

/// Differences shown per kind; the rest is counted and stays in `verifier_work.differences`.
const EXAMPLES: i64 = 5;

/// A column of a source table. `name` is quoted by the server.
struct Column {
    name: String,
    /// The name as it is, which is the key of the column in an event.
    plain: String,
    /// The type the work database gives the column: the source's, or `text` for a type the
    /// work database does not have (an enum, a domain).
    data_type: String,
    /// Whether the column is read from the source as text.
    as_text: bool,
    /// Part of what identifies a row: the replica identity, or the primary key of a table
    /// whose identity is the whole row.
    key: bool,
}

struct Table {
    /// As the server quotes it: `public.orders`.
    name: String,
    /// Number in the work database: `source_1`, `rebuilt_1`.
    n: usize,
    columns: Vec<Column>,
}

impl Table {
    fn keys(&self) -> impl Iterator<Item = &Column> {
        self.columns.iter().filter(|c| c.key)
    }

    fn has_key(&self) -> bool {
        self.keys().next().is_some()
    }
}

fn literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

fn tables(source: &mut impl GenericClient) -> Result<Vec<Table>> {
    let mut tables = vec![];
    for row in source.query(
        "SELECT c.oid, quote_ident(n.nspname) || '.' || quote_ident(c.relname), c.relreplident::text
         FROM pg_publication_tables p
         JOIN pg_namespace n ON n.nspname = p.schemaname
         JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = p.tablename
         WHERE p.pubname = $1 ORDER BY 2",
        &[&publication()],
    )? {
        let oid: u32 = row.get(0);
        let columns = source
            .query(
                "SELECT quote_ident(a.attname), a.attname::text,
                        format_type(a.atttypid, a.atttypmod),
                        t.typnamespace = 'pg_catalog'::regnamespace,
                        EXISTS (SELECT FROM pg_index i
                                WHERE i.indrelid = a.attrelid AND a.attnum = ANY (i.indkey)
                                  AND CASE c.relreplident WHEN 'i' THEN i.indisreplident
                                                          WHEN 'n' THEN false
                                                          ELSE i.indisprimary END)
                 FROM pg_attribute a
                 JOIN pg_class c ON c.oid = a.attrelid
                 JOIN pg_type t ON t.oid = a.atttypid
                 -- A generated column is not published, unless the publication asks for it.
                 WHERE a.attrelid = $1 AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = ''
                 ORDER BY a.attnum",
                &[&oid],
            )?
            .iter()
            .map(|row| {
                let built_in: bool = row.get(3);
                Column {
                    name: row.get(0),
                    plain: row.get(1),
                    data_type: if built_in { row.get(2) } else { "text".into() },
                    as_text: !built_in,
                    key: row.get(4),
                }
            })
            .collect();
        tables.push(Table {
            name: row.get(1),
            n: tables.len() + 1,
            columns,
        });
    }
    ensure!(
        !tables.is_empty(),
        "the publication {} has no table, or does not exist",
        publication()
    );
    Ok(tables)
}

/// The tables every run starts with. Unlogged: they are rebuilt every time.
const SCHEMA: &str = "
DROP SCHEMA IF EXISTS verifier_work CASCADE;
CREATE SCHEMA verifier_work;
CREATE UNLOGGED TABLE verifier_work.events (
  tbl text NOT NULL, commit_lsn pg_lsn NOT NULL, event_index bigint NOT NULL, op text NOT NULL,
  key jsonb, before jsonb, after jsonb, partial boolean NOT NULL);
CREATE UNLOGGED TABLE verifier_work.differences (
  tbl text NOT NULL, kind text NOT NULL, source_row text, rebuilt_row text);";

/// A TRUNCATE ends everything of its table before it, and so does the beginning of a
/// snapshot. The events of a snapshot have the position before the one it was made at, so
/// they come before the changes that were not in it.
const CUT: &str = "
CREATE INDEX ON verifier_work.events (tbl);
DELETE FROM verifier_work.events e
USING (SELECT DISTINCT ON (tbl) tbl, commit_lsn, event_index FROM verifier_work.events
       WHERE op IN ('TRUNCATE', 'SNAPSHOT_BEGIN') ORDER BY tbl, commit_lsn DESC, event_index DESC) t
WHERE e.tbl = t.tbl AND (e.commit_lsn, e.event_index) <= (t.commit_lsn, t.event_index);
ANALYZE verifier_work.events;";

fn tables_sql(table: &Table) -> String {
    let defs: Vec<String> = table
        .columns
        .iter()
        .map(|c| format!("{} {}", c.name, c.data_type))
        .collect();
    format!(
        "CREATE UNLOGGED TABLE verifier_work.source_{n} ({});
         CREATE UNLOGGED TABLE verifier_work.rebuilt_{n} (LIKE verifier_work.source_{n});",
        defs.join(", "),
        n = table.n
    )
}

fn source_sql(table: &Table) -> String {
    let columns: Vec<String> = table
        .columns
        .iter()
        .map(|c| {
            if c.as_text {
                format!("{}::text", c.name)
            } else {
                c.name.clone()
            }
        })
        .collect();
    format!("SELECT {} FROM {}", columns.join(", "), table.name)
}

/// The key of a row that is a JSON object, as one value.
fn key_of(table: &Table, object: &str) -> String {
    let parts: Vec<String> = table
        .keys()
        .map(|c| format!("{object}->{}", literal(&c.plain)))
        .collect();
    format!("jsonb_build_array({})", parts.join(", "))
}

/// A row that is a JSON object, as a row of the table. Each value goes through its text
/// into the column's type: a number or a boolean of the event as it is written, and a text
/// as the type reads it. For `json` and `jsonb` that is the document;
/// `jsonb_populate_record` would make the text a JSON string.
fn typed(table: &Table, object: &str) -> String {
    let values: Vec<String> = table
        .columns
        .iter()
        .map(|c| format!("({object}->>{})::{}", literal(&c.plain), c.data_type))
        .collect();
    values.join(", ")
}

/// The touches of a table with a key, and the rows that the last touch of their key decides
/// alone. What is left in `pending` needs values of earlier events.
fn touches_sql(table: &Table) -> String {
    // The key before the change: in `key` when the identity named columns at that change,
    // in the old row when it was the whole row. Per event, because DDL can change it.
    let old = key_of(table, "coalesce(key, before)");
    let new = key_of(table, "after");
    let name = literal(&table.name);
    format!(
        "DROP TABLE IF EXISTS verifier_work.touch, verifier_work.pending;
         CREATE UNLOGGED TABLE verifier_work.touch AS
         SELECT {old} AS key, commit_lsn, event_index, 0 AS part, NULL::jsonb AS after,
                false AS partial, NULL::jsonb AS old_key
         FROM verifier_work.events WHERE tbl = {name} AND op IN ('UPDATE', 'DELETE')
         UNION ALL
         SELECT {new}, commit_lsn, event_index, 1, after, partial,
                CASE WHEN op = 'UPDATE' THEN {old} END
         FROM verifier_work.events WHERE tbl = {name} AND op IN ('INSERT', 'UPDATE', 'READ');
         CREATE INDEX ON verifier_work.touch (key, commit_lsn, event_index, part);
         ANALYZE verifier_work.touch;
         -- row: what is known of the row so far. look_key, commit_lsn, event_index: the
         -- event whose new row was incomplete, and the key the row had before it.
         CREATE UNLOGGED TABLE verifier_work.pending AS
         SELECT key AS final_key, after AS row, partial, commit_lsn, event_index, old_key AS look_key
         FROM (SELECT DISTINCT ON (key) * FROM verifier_work.touch
               ORDER BY key, commit_lsn DESC, event_index DESC, part DESC) last
         WHERE part = 1;
         INSERT INTO verifier_work.rebuilt_{n}
         SELECT {typed} FROM verifier_work.pending WHERE NOT partial;
         DELETE FROM verifier_work.pending WHERE NOT partial;",
        n = table.n,
        typed = typed(table, "row")
    )
}

/// One step back for every row that is still incomplete: the event that touched the row
/// before, which must have left it there. A row for which there is none (it is older than
/// the events, or an event is missing) is rebuilt with what is known and shows as different.
fn step_sql(table: &Table) -> String {
    format!(
        "DROP TABLE IF EXISTS verifier_work.step;
         CREATE UNLOGGED TABLE verifier_work.step AS
         SELECT p.final_key, coalesce(t.after, '{{}}') || p.row AS row,
                coalesce(t.part = 1 AND t.partial, false) AS partial,
                t.commit_lsn, t.event_index, t.old_key AS look_key
         FROM verifier_work.pending p
         LEFT JOIN LATERAL (
           SELECT * FROM verifier_work.touch t
           WHERE t.key = p.look_key AND (t.commit_lsn, t.event_index) < (p.commit_lsn, p.event_index)
           ORDER BY t.commit_lsn DESC, t.event_index DESC, t.part DESC LIMIT 1) t ON true;
         INSERT INTO verifier_work.rebuilt_{n}
         SELECT {typed} FROM verifier_work.step WHERE NOT partial;
         TRUNCATE verifier_work.pending;
         INSERT INTO verifier_work.pending
         SELECT final_key, row, partial, commit_lsn, event_index, look_key
         FROM verifier_work.step WHERE partial;",
        n = table.n,
        typed = typed(table, "row")
    )
}

// The rows are named so that no column of a table is taken for them (`r`, `s`).
fn compare_sql(table: &Table) -> String {
    let (n, name) = (table.n, literal(&table.name));
    if !table.has_key() {
        // Rows that nothing tells apart: as many of each in both.
        return format!(
            "INSERT INTO verifier_work.differences
             SELECT {name}, CASE WHEN coalesce(r.n, 0) < coalesce(s.n, 0) THEN 'missing' ELSE 'extra' END,
                    CASE WHEN s.n IS NOT NULL THEN s.n || ' x ' || row END,
                    CASE WHEN r.n IS NOT NULL THEN r.n || ' x ' || row END
             FROM (SELECT (in_source.*)::text AS row, count(*) AS n FROM verifier_work.source_{n} in_source GROUP BY 1) s
             FULL JOIN (SELECT (in_events.*)::text AS row, count(*) AS n FROM verifier_work.rebuilt_{n} in_events GROUP BY 1) r
             USING (row)
             WHERE s.n IS DISTINCT FROM r.n"
        );
    }
    let join: Vec<String> = table
        .keys()
        .map(|c| format!("in_source.{0} = in_events.{0}", c.name))
        .collect();
    let first = &table.keys().next().expect("has a key").name;
    format!(
        "INSERT INTO verifier_work.differences
         SELECT {name}, CASE WHEN in_events.{first} IS NULL THEN 'missing'
                             WHEN in_source.{first} IS NULL THEN 'extra' ELSE 'different' END,
                CASE WHEN in_source.{first} IS NULL THEN NULL ELSE (in_source.*)::text END,
                CASE WHEN in_events.{first} IS NULL THEN NULL ELSE (in_events.*)::text END
         FROM verifier_work.source_{n} in_source FULL JOIN verifier_work.rebuilt_{n} in_events ON {}
         WHERE in_source.{first} IS NULL OR in_events.{first} IS NULL
            OR (in_source.*)::text IS DISTINCT FROM (in_events.*)::text",
        join.join(" AND ")
    )
}

/// Rebuilds one table from `verifier_work.events`. Returns the rows it has then.
fn rebuild(work: &mut Client, table: &Table) -> Result<i64> {
    let (n, name) = (table.n, literal(&table.name));
    if table.has_key() {
        work.batch_execute(&touches_sql(table))?;
        // Every step goes back at least one event, so this ends.
        loop {
            let pending: i64 = work
                .query_one("SELECT count(*) FROM verifier_work.pending", &[])?
                .get(0);
            if pending == 0 {
                break;
            }
            work.batch_execute(&step_sql(table))?;
        }
    } else {
        let changed: i64 = work
            .query_one(
                "SELECT count(*) FROM verifier_work.events WHERE tbl = $1 AND op IN ('UPDATE', 'DELETE')",
                &[&table.name],
            )?
            .get(0);
        if changed > 0 {
            bail!(
                "{} has no key and {changed} UPDATE or DELETE events: which rows they changed \
                 cannot be told",
                table.name
            );
        }
        work.batch_execute(&format!(
            "INSERT INTO verifier_work.rebuilt_{n}
             SELECT {} FROM verifier_work.events WHERE tbl = {name} AND op IN ('INSERT', 'READ')",
            typed(table, "after")
        ))?;
    }
    Ok(work
        .query_one(
            &format!("SELECT count(*) FROM verifier_work.rebuilt_{n}"),
            &[],
        )?
        .get(0))
}

/// Streams the result of `select` on `from` into `table` on `to`.
pub(crate) fn copy(from: &mut Client, select: &str, to: &mut Client, table: &str) -> Result<u64> {
    let mut reader = from
        .copy_out(&format!("COPY ({select}) TO STDOUT"))
        .with_context(|| format!("reading for {table}"))?;
    let mut writer = to.copy_in(&format!("COPY {table} FROM STDIN"))?;
    io::copy(&mut reader, &mut writer)?;
    writer.finish().with_context(|| format!("writing {table}"))
}

pub struct Outcome {
    /// Of a comparison while the source is written to: where it was cut.
    boundary: Option<String>,
    tables: usize,
    source_rows: u64,
    events: u64,
    rebuilt_rows: i64,
    /// In the source, not in the rebuilt table.
    missing: i64,
    /// In the rebuilt table, not in the source.
    extra: i64,
    /// In both, with different values.
    different: i64,
    /// `(kind, table, source row, rebuilt row)`
    examples: Vec<(String, String, Option<String>, Option<String>)>,
}

impl Outcome {
    pub fn matches(&self) -> bool {
        self.missing == 0 && self.extra == 0 && self.different == 0
    }
}

impl fmt::Display for Outcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(boundary) = &self.boundary {
            writeln!(f, "{boundary}")?;
        }
        writeln!(
            f,
            "state tables={} source_rows={} events={} rebuilt_rows={} missing={} extra={} different={}",
            self.tables,
            self.source_rows,
            self.events,
            self.rebuilt_rows,
            self.missing,
            self.extra,
            self.different
        )?;
        for (kind, table, source, rebuilt) in &self.examples {
            writeln!(
                f,
                "{kind} table={table} source={} rebuilt={}",
                source.as_deref().unwrap_or("-"),
                rebuilt.as_deref().unwrap_or("-")
            )?;
        }
        Ok(())
    }
}

/// The transactions an ordinary snapshot of the source saw, and the positions around it:
/// what a comparison while the source is written to is cut by (notes/v0.8-spec.md 3.5).
#[derive(Debug, PartialEq)]
struct Boundary {
    /// `pg_current_snapshot()`: the oldest transaction that was running, the first one that
    /// had not begun, and those in between that were running. 64 bits.
    xmin: u64,
    xmax: u64,
    running: Vec<u64>,
    /// The end of the WAL before the snapshot was made,
    before: String,
    /// and after it: the commit of every transaction the snapshot saw is before this one.
    after: String,
}

const XIDS: u64 = 1 << 32;

impl Boundary {
    fn new(snapshot: &str, before: String, after: String) -> Result<Self> {
        let mut parts = snapshot.split(':');
        let mut number = |what| -> Result<u64> {
            let text: &str = parts
                .next()
                .with_context(|| format!("{snapshot}: no {what}"))?;
            text.parse().with_context(|| format!("{snapshot}: {what}"))
        };
        let (xmin, xmax) = (number("xmin")?, number("xmax")?);
        let running = parts
            .next()
            .unwrap_or("")
            .split(',')
            .filter(|x| !x.is_empty())
            .map(|x| x.parse().with_context(|| format!("{snapshot}: {x}")))
            .collect::<Result<Vec<u64>>>()?;
        ensure!(
            xmin <= xmax && xmax - xmin < XIDS / 2,
            "{snapshot}: a transaction has been open for {} transaction ids; an event's 32 bits \
             do not tell which side of it a transaction is on",
            xmax.saturating_sub(xmin)
        );
        Ok(Self {
            xmin,
            xmax,
            running,
            before,
            after,
        })
    }

    /// Whether the snapshot saw the transaction an event names. An event has 32 bits of the
    /// id, so the id is placed relative to `xmin`: the half of the circle behind it ended
    /// before the snapshot, and ahead of it a transaction was seen if it had begun and was
    /// not running. (Asking for "below xmax" first, as 3.5 was drafted, was wrong: a
    /// transaction whose commit is in the WAL can still be running for a snapshot.)
    #[cfg(test)]
    fn saw(&self, xid: u32) -> bool {
        let ahead = (u64::from(xid) + XIDS - self.xmin % XIDS) % XIDS;
        ahead >= XIDS / 2
            || (ahead < self.xmax - self.xmin
                && !self.running.iter().any(|r| r % XIDS == u64::from(xid)))
    }

    /// `saw` as a condition on the column `xid`. An event of a snapshot has none.
    fn saw_sql(&self, xid: &str) -> String {
        let ahead = format!("({xid} + {XIDS} - {}) % {XIDS}", self.xmin % XIDS);
        let running: Vec<String> = self
            .running
            .iter()
            .map(|r| (r % XIDS).to_string())
            .collect();
        format!(
            "({xid} IS NULL OR {ahead} >= {} OR ({ahead} < {} AND NOT {xid} = ANY ('{{{}}}'::bigint[])))",
            XIDS / 2,
            self.xmax - self.xmin,
            running.join(",")
        )
    }
}

/// A comparison while the source is written to.
pub struct Online<'a> {
    /// Called with the position up to which the sink must be complete before its events
    /// are read, and the sink. An error: the comparison cannot be made.
    pub ready: &'a mut dyn FnMut(&str, &mut Client) -> Result<()>,
}

/// How often the source is read again when a table changed under the comparison.
const ATTEMPTS: usize = 5;

/// The tables of `all` that were asked for; all of them when none was.
fn chosen(all: Vec<Table>, names: &[String]) -> Result<Vec<Table>> {
    if names.is_empty() {
        return Ok(all);
    }
    for name in names {
        ensure!(
            all.iter().any(|t| t.name == *name),
            "{name} is not a table of the publication {} (as the server writes it: public.orders)",
            publication()
        );
    }
    let mut tables: Vec<Table> = all
        .into_iter()
        .filter(|t| names.contains(&t.name))
        .collect();
    for (n, table) in tables.iter_mut().enumerate() {
        table.n = n + 1;
    }
    Ok(tables)
}

/// Copies the published tables into the work database under one snapshot. `online`: the
/// source is written to, so the snapshot's transactions are recorded and the tables are
/// locked against what a snapshot does not protect from.
fn read_source(
    source: &mut Client,
    work: &mut Client,
    names: &[String],
    online: bool,
) -> Result<(Vec<Table>, u64, Option<Boundary>)> {
    work.batch_execute(SCHEMA)
        .context("creating schema verifier_work")?;
    let before: String = source
        .query_one("SELECT pg_current_wal_insert_lsn()::text", &[])?
        .get(0);
    // One snapshot for all tables.
    let mut snapshot = source
        .build_transaction()
        .isolation_level(postgres::IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()?;
    let boundary = if online {
        // The first statement makes the snapshot. The insert position, not the one written
        // or flushed: a commit that did not wait for its flush is seen before it is written.
        let text: String = snapshot
            .query_one("SELECT pg_current_snapshot()::text", &[])?
            .get(0);
        let after: String = snapshot
            .query_one("SELECT pg_current_wal_insert_lsn()::text", &[])?
            .get(0);
        Some(Boundary::new(&text, before, after)?)
    } else {
        None
    };
    let tables = chosen(tables(&mut snapshot)?, names)?;
    if online {
        // TRUNCATE and an ALTER TABLE that writes the table again leave a snapshot that is
        // older an empty table. The lock keeps them away from now on; one that committed
        // between the snapshot and the lock shows as another file than the snapshot knows.
        let names: Vec<&str> = tables.iter().map(|t| t.name.as_str()).collect();
        snapshot
            .batch_execute(&format!(
                "SET LOCAL lock_timeout = '10s'; LOCK TABLE {} IN ACCESS SHARE MODE",
                names.join(", ")
            ))
            .context("locking the tables")?;
        let changed = snapshot.query(
            "SELECT t FROM unnest($1::text[]) t
             WHERE (SELECT relfilenode FROM pg_class WHERE oid = t::regclass)
                   IS DISTINCT FROM pg_relation_filenode(t::regclass)",
            &[&names],
        )?;
        if let Some(row) = changed.first() {
            bail!(
                "{} was truncated or written again after the snapshot was made",
                row.get::<_, String>(0)
            );
        }
    }
    let mut source_rows = 0;
    for table in &tables {
        work.batch_execute(&tables_sql(table))
            .with_context(|| format!("creating the work tables of {}", table.name))?;
        let mut reader = snapshot
            .copy_out(&format!("COPY ({}) TO STDOUT", source_sql(table)))
            .with_context(|| format!("reading {}", table.name))?;
        let mut writer =
            work.copy_in(&format!("COPY verifier_work.source_{} FROM STDIN", table.n))?;
        io::copy(&mut reader, &mut writer)?;
        source_rows += writer
            .finish()
            .with_context(|| format!("copying {}", table.name))?;
    }
    snapshot.commit()?;
    Ok((tables, source_rows, boundary))
}

/// The events as rows of `verifier_work.events`. `saw`: only those of the transactions a
/// snapshot saw, and of the schema versions they knew. `names`: only of these tables.
fn events_sql(saw: Option<&str>, names: &[String]) -> String {
    // A JSON null is the absence of that part of the event. An event whose schema version
    // is not recorded has no table and is left out: its row is then missing.
    // The table is known by the name of its newest version: it may have been renamed.
    // A column that a later version does not have was dropped; if it is there again
    // under the same name, the rows of before have NULL in it, so its values of then
    // are left out (notes/v0.5-spec.md 3.7).
    // `gone` is MATERIALIZED: left to the planner it was worked out again for every event
    // (a scan of all versions each time), and a sink of 0.9 million events and 3,100
    // versions took nine minutes to copy (notes/dev-log-v0.9.md, Step 6).
    let recorded = match saw {
        // A version that an event the snapshot did not see brought is not there yet.
        Some(saw) => format!(
            "SELECT s.* FROM public.row_schemas s
             JOIN (SELECT relation_oid, max(schema_version) AS newest FROM public.row_events e
                   WHERE {saw} GROUP BY 1) m ON m.relation_oid = s.relation_oid AND s.version <= m.newest"
        ),
        None => "SELECT * FROM public.row_schemas".into(),
    };
    let mut only = String::new();
    if let Some(saw) = saw {
        only.push_str(&format!(" AND {saw}"));
    }
    if !names.is_empty() {
        let names: Vec<String> = names.iter().map(|n| literal(n)).collect();
        only.push_str(&format!(" AND n.name IN ({})", names.join(", ")));
    }
    format!(
        "WITH recorded AS ({recorded}),
         versions AS (
           SELECT relation_oid, version,
                  ARRAY(SELECT c->>'name' FROM jsonb_array_elements(columns) c) AS names
           FROM recorded),
         gone AS MATERIALIZED (
           SELECT a.relation_oid, a.version,
                  ARRAY(SELECT n FROM unnest(a.names) n
                        WHERE EXISTS (SELECT FROM versions b
                                      WHERE b.relation_oid = a.relation_oid AND b.version > a.version
                                        AND NOT n = ANY (b.names))) AS names
           FROM versions a),
         newest AS (
           SELECT DISTINCT ON (relation_oid) relation_oid,
                  quote_ident(schema_name) || '.' || quote_ident(table_name) AS name
           FROM recorded ORDER BY relation_oid, version DESC)
         SELECT n.name, e.commit_lsn, e.event_index, e.event->>'op', nullif(e.event->'key', 'null'),
                nullif(e.event->'before', 'null'), nullif(e.event->'after', 'null') - g.names,
                e.event ? 'unchanged'
         FROM public.row_events e
         JOIN gone g ON g.relation_oid = e.relation_oid AND g.version = e.schema_version
         JOIN newest n ON n.relation_oid = e.relation_oid
         WHERE true{only}"
    )
}

/// `online`: the source is written to (notes/v0.8-spec.md 3.5). `names`: the tables to
/// compare, as the server writes them; none: every table of the publication.
pub fn run(
    source: &mut Client,
    sink: &mut Client,
    work: &mut Client,
    mut online: Option<Online<'_>>,
    names: &[String],
) -> Result<Outcome> {
    let mut attempt = 1;
    let (tables, source_rows, boundary) = loop {
        match read_source(source, work, names, online.is_some()) {
            Ok(read) => break read,
            // While the source is written to, a table can change between the snapshot and
            // its reading (DDL, TRUNCATE): another snapshot is made.
            Err(e) if online.is_some() && attempt < ATTEMPTS => {
                warn!(
                    attempt,
                    "the source could not be read under one snapshot, once more: {e:#}"
                );
                attempt += 1;
                sleep(Duration::from_secs(1));
            }
            Err(e) => return Err(e),
        }
    };
    let mut cut = None;
    if let (Some(online), Some(boundary)) = (online.as_mut(), &boundary) {
        info!(
            xmin = boundary.xmin,
            xmax = boundary.xmax,
            running = boundary.running.len(),
            upto = %boundary.after,
            "the source is copied; waiting for the sink"
        );
        (online.ready)(&boundary.after, sink)?;
        let saw = boundary.saw_sql("e.xid");
        // A snapshot of the pipeline that was made after this one holds rows this one
        // did not see, and they have no transaction to tell them by.
        let later = sink.query(
            "SELECT quote_ident(schema_name) || '.' || quote_ident(table_name), state FROM public.row_snapshots
             WHERE state IN ('pending', 'copying') OR (state = 'done' AND snapshot_lsn >= $1::text::pg_lsn)",
            &[&boundary.before],
        )?;
        if let Some(row) = later.first() {
            bail!(
                "the pipeline is reading {} again, or did since the comparison began ({}): \
                 compare when its snapshot is done",
                row.get::<_, String>(0),
                row.get::<_, String>(1)
            );
        }
        let left_out: i64 = sink
            .query_one(
                &format!("SELECT count(*) FROM public.row_events e WHERE NOT {saw}"),
                &[],
            )?
            .get(0);
        cut = Some((
            format!(
                "boundary xmin={} xmax={} running={} position={} events_after={left_out}",
                boundary.xmin,
                boundary.xmax,
                boundary.running.len(),
                boundary.after
            ),
            saw,
        ));
    }
    let events = copy(
        sink,
        &events_sql(cut.as_ref().map(|(_, saw)| saw.as_str()), names),
        work,
        "verifier_work.events",
    )?;
    info!(
        tables = tables.len(),
        source_rows, events, "copied to the work database"
    );
    work.batch_execute(CUT)
        .context("applying TRUNCATE to the events")?;

    let mut outcome = Outcome {
        boundary: cut.map(|(line, _)| line),
        tables: tables.len(),
        source_rows,
        events,
        rebuilt_rows: 0,
        missing: 0,
        extra: 0,
        different: 0,
        examples: vec![],
    };
    for table in &tables {
        outcome.rebuilt_rows += rebuild(work, table)
            .with_context(|| format!("rebuilding {} from the events", table.name))?;
        work.batch_execute(&compare_sql(table))
            .with_context(|| format!("comparing {}", table.name))?;
    }
    for row in work.query(
        "SELECT kind, count(*) FROM verifier_work.differences GROUP BY kind",
        &[],
    )? {
        let count: i64 = row.get(1);
        match row.get::<_, &str>(0) {
            "missing" => outcome.missing = count,
            "extra" => outcome.extra = count,
            _ => outcome.different = count,
        }
    }
    for row in work.query(
        "SELECT kind, tbl, left(source_row, 400), left(rebuilt_row, 400) FROM (
           SELECT *, row_number() OVER (PARTITION BY kind ORDER BY tbl, source_row, rebuilt_row) AS place
           FROM verifier_work.differences) d
         WHERE place <= $1 ORDER BY kind, place",
        &[&EXAMPLES],
    )? {
        outcome
            .examples
            .push((row.get(0), row.get(1), row.get(2), row.get(3)));
    }
    Ok(outcome)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn column(name: &str, data_type: &str, key: bool) -> Column {
        Column {
            name: name.into(),
            plain: name.trim_matches('"').into(),
            data_type: data_type.into(),
            as_text: false,
            key,
        }
    }

    fn table(identity: char) -> Table {
        Table {
            name: "public.t".into(),
            n: 3,
            columns: vec![
                column("tenant", "integer", identity != 'n'),
                column("\"order id\"", "bigint", identity != 'n'),
                column("it's", "text", false),
            ],
        }
    }

    #[test]
    fn the_key_of_a_touch_is_the_whole_key() {
        let sql = touches_sql(&table('d'));
        // Before the change the key is in `key`, after it in the new row.
        assert!(sql.contains(
            "SELECT jsonb_build_array(coalesce(key, before)->'tenant', coalesce(key, before)->'order id') AS key"
        ));
        assert!(sql
            .contains("SELECT jsonb_build_array(after->'tenant', after->'order id'), commit_lsn"));
        assert!(sql.contains(
            "SELECT (row->>'tenant')::integer, (row->>'order id')::bigint, (row->>'it''s')::text \
             FROM verifier_work.pending WHERE NOT partial"
        ));
        // With the whole row as identity there is no `key`; the old row has it. Which of
        // the two an event has is decided event by event.
        assert!(touches_sql(&table('f')).contains(
            "SELECT jsonb_build_array(coalesce(key, before)->'tenant', coalesce(key, before)->'order id') AS key"
        ));
        assert!(compare_sql(&table('d'))
            .contains("ON in_source.tenant = in_events.tenant AND in_source.\"order id\" = in_events.\"order id\""));
        assert!(tables_sql(&table('d'))
            .contains("source_3 (tenant integer, \"order id\" bigint, it's text)"));
    }

    #[test]
    fn a_table_without_a_key_is_compared_as_a_multiset() {
        let table = table('n');
        assert!(!table.has_key());
        let sql = compare_sql(&table);
        assert!(sql.contains("GROUP BY 1") && sql.contains("s.n IS DISTINCT FROM r.n"));
    }

    #[test]
    fn a_type_the_work_database_lacks_is_read_as_text() {
        let mut table = table('d');
        table.columns[2].as_text = true;
        assert_eq!(
            source_sql(&table),
            "SELECT tenant, \"order id\", it's::text FROM public.t"
        );
    }

    #[test]
    fn a_snapshot_saw_what_had_ended_when_it_was_made() {
        let boundary = Boundary::new("100:110:103,107", "0/1".into(), "0/2".into()).unwrap();
        for (xid, saw) in [
            (99, true),
            (100, true),
            (103, false),
            (104, true),
            (107, false),
            (109, true),
            (110, false),
            (5000, false),
        ] {
            assert_eq!(boundary.saw(xid), saw, "{xid}");
        }
        assert!(
            boundary.saw(u32::MAX - 5),
            "long ago, before the ids began again"
        );
        let sql = boundary.saw_sql("e.xid");
        assert_eq!(
            sql,
            "(e.xid IS NULL OR (e.xid + 4294967296 - 100) % 4294967296 >= 2147483648 OR \
             ((e.xid + 4294967296 - 100) % 4294967296 < 10 AND NOT e.xid = ANY ('{103,107}'::bigint[])))"
        );
        // The ids began again between xmin and xmax: an event has the low 32 bits.
        let across = Boundary::new(
            "4294967290:4294967300:4294967295",
            "0/1".into(),
            "0/2".into(),
        )
        .unwrap();
        for (xid, saw) in [
            (4294967289u32, true),
            (4294967290, true),
            (4294967295, false),
            (0, true),
            (3, true),
            (4, false),
        ] {
            assert_eq!(across.saw(xid), saw, "{xid}");
        }
        assert!(Boundary::new("7:7:", "0/1".into(), "0/2".into())
            .unwrap()
            .running
            .is_empty());
        assert!(Boundary::new("7:9999999999:", "0/1".into(), "0/2".into()).is_err());
        assert!(Boundary::new("x", "0/1".into(), "0/2".into()).is_err());
    }

    #[test]
    fn the_events_of_a_comparison_are_those_the_snapshot_saw() {
        let all = events_sql(None, &[]);
        assert!(
            all.contains("WITH recorded AS (SELECT * FROM public.row_schemas)")
                && all.ends_with("WHERE true")
        );
        // Worked out once, not for every event.
        assert!(all.contains("gone AS MATERIALIZED ("));
        let some = events_sql(Some("SAW"), &["public.it's".into()]);
        assert!(some.contains("WHERE SAW GROUP BY 1"));
        assert!(some.ends_with("WHERE true AND SAW AND n.name IN ('public.it''s')"));
    }

    #[test]
    fn the_outcome_says_what_differs() {
        let mut outcome = Outcome {
            boundary: None,
            tables: 2,
            source_rows: 2,
            events: 3,
            rebuilt_rows: 2,
            missing: 0,
            extra: 0,
            different: 0,
            examples: vec![],
        };
        assert!(outcome.matches());
        outcome.different = 1;
        outcome.examples.push((
            "different".into(),
            "public.t".into(),
            Some("(1,a)".into()),
            Some("(1,b)".into()),
        ));
        assert!(!outcome.matches());
        assert_eq!(
            outcome.to_string(),
            "state tables=2 source_rows=2 events=3 rebuilt_rows=2 missing=0 extra=0 different=1\n\
             different table=public.t source=(1,a) rebuilt=(1,b)\n"
        );
    }
}
