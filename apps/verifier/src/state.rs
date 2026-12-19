//! Final-state comparison: the table rebuilt from the stored events must equal the source
//! table. Assumes that writes have stopped, that the pipeline has caught up, and that every
//! row of the source table was created after the replication slot.
//!
//! PostgreSQL does the work. The source rows and the events are copied into the work
//! database, the events are turned back into rows of the source's column types there, and
//! the two tables are compared by primary key. Nothing is held in this program's memory.
use anyhow::{ensure, Context, Result};
use postgres::Client;
use std::{fmt, io};
use tracing::info;

const TABLE: &str = "public.orders";
/// Differences shown per kind; the rest is counted and stays in `verifier_work.differences`.
const EXAMPLES: i64 = 5;

/// A column of the source table. `name` and `data_type` are already quoted by the server.
struct Column {
    name: String,
    /// The name as it is, which is the key of the column in an event.
    plain: String,
    data_type: String,
    key: bool,
}

fn columns(source: &mut Client) -> Result<Vec<Column>> {
    let rows = source.query(
        "SELECT quote_ident(a.attname), a.attname::text, format_type(a.atttypid, a.atttypmod),
                EXISTS (SELECT FROM pg_index i WHERE i.indrelid = a.attrelid AND i.indisprimary
                        AND a.attnum = ANY (i.indkey))
         FROM pg_attribute a
         WHERE a.attrelid = $1::text::regclass AND a.attnum > 0 AND NOT a.attisdropped
         ORDER BY a.attnum",
        &[&TABLE],
    )?;
    let columns: Vec<Column> = rows
        .iter()
        .map(|row| Column {
            name: row.get(0),
            plain: row.get(1),
            data_type: row.get(2),
            key: row.get(3),
        })
        .collect();
    ensure!(
        columns.iter().any(|c| c.key),
        "{TABLE} has no primary key to compare by"
    );
    Ok(columns)
}

fn names(columns: &[Column]) -> String {
    let names: Vec<&str> = columns.iter().map(|c| c.name.as_str()).collect();
    names.join(", ")
}

/// The tables of one run. Unlogged: they are rebuilt every time.
fn schema_sql(columns: &[Column]) -> String {
    let defs: Vec<String> = columns
        .iter()
        .map(|c| format!("{} {}", c.name, c.data_type))
        .collect();
    format!(
        "DROP SCHEMA IF EXISTS verifier_work CASCADE;
         CREATE SCHEMA verifier_work;
         CREATE UNLOGGED TABLE verifier_work.source ({});
         CREATE UNLOGGED TABLE verifier_work.rebuilt (LIKE verifier_work.source);
         CREATE UNLOGGED TABLE verifier_work.events (
           commit_lsn pg_lsn NOT NULL, event_index integer NOT NULL, op text NOT NULL,
           before jsonb, after jsonb)",
        defs.join(", ")
    )
}

/// Replays the events as a set. An event touches the key of its `before` row, which is gone
/// afterwards, and then the key of its `after` row, which exists afterwards. The last touch
/// of each key decides whether the row exists and what it contains. This also holds when an
/// UPDATE changes the primary key, where "the last event of an id" would not.
fn rebuild_sql(columns: &[Column]) -> String {
    let key: Vec<String> = columns
        .iter()
        .filter(|c| c.key)
        .map(|c| format!("(r).{}", c.name))
        .collect();
    // Each value goes through its text into the column's type: a number or a boolean of
    // the event as it is written, and a text as the type reads it. For `json` and `jsonb`
    // that is the document; `jsonb_populate_record` would make the text a JSON string.
    let row = |side: &str| {
        let values: Vec<String> = columns
            .iter()
            .map(|c| {
                format!(
                    "({side}->>'{}')::{}",
                    c.plain.replace('\'', "''"),
                    c.data_type
                )
            })
            .collect();
        format!("ROW({})::verifier_work.source", values.join(", "))
    };
    let touch = |side: &str, part: u8, present: bool| {
        format!(
            "SELECT commit_lsn, event_index, {part} AS part, {present} AS present, r,
                    ROW({key})::text AS key
             FROM (SELECT commit_lsn, event_index, {row} AS r
                   FROM verifier_work.events WHERE {side} IS NOT NULL OFFSET 0) {side}_rows",
            key = key.join(", "),
            row = row(side)
        )
    };
    format!(
        "INSERT INTO verifier_work.rebuilt
         SELECT (r).* FROM (
           SELECT DISTINCT ON (key) present, r FROM ({} UNION ALL {}) touch
           ORDER BY key, commit_lsn DESC, event_index DESC, part DESC) last
         WHERE present",
        touch("before", 0, false),
        touch("after", 1, true)
    )
}

fn compare_sql(columns: &[Column]) -> String {
    let keys: Vec<&Column> = columns.iter().filter(|c| c.key).collect();
    let join: Vec<String> = keys
        .iter()
        .map(|c| format!("s.{0} = r.{0}", c.name))
        .collect();
    let first = &keys[0].name;
    format!(
        "CREATE UNLOGGED TABLE verifier_work.differences AS
         SELECT CASE WHEN r.{first} IS NULL THEN 'missing'
                     WHEN s.{first} IS NULL THEN 'extra' ELSE 'different' END AS kind,
                CASE WHEN s.{first} IS NULL THEN NULL ELSE s::text END AS source_row,
                CASE WHEN r.{first} IS NULL THEN NULL ELSE r::text END AS rebuilt_row
         FROM verifier_work.source s FULL JOIN verifier_work.rebuilt r ON {}
         WHERE s.{first} IS NULL OR r.{first} IS NULL OR s::text IS DISTINCT FROM r::text",
        join.join(" AND ")
    )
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
    source_rows: u64,
    events: u64,
    rebuilt_rows: i64,
    /// In the source, not in the rebuilt table.
    missing: i64,
    /// In the rebuilt table, not in the source.
    extra: i64,
    /// In both, with different values.
    different: i64,
    /// `(kind, source row, rebuilt row)`
    examples: Vec<(String, Option<String>, Option<String>)>,
}

impl Outcome {
    pub fn matches(&self) -> bool {
        self.missing == 0 && self.extra == 0 && self.different == 0
    }
}

impl fmt::Display for Outcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "state source_rows={} events={} rebuilt_rows={} missing={} extra={} different={}",
            self.source_rows,
            self.events,
            self.rebuilt_rows,
            self.missing,
            self.extra,
            self.different
        )?;
        for (kind, source, rebuilt) in &self.examples {
            writeln!(
                f,
                "{kind} source={} rebuilt={}",
                source.as_deref().unwrap_or("-"),
                rebuilt.as_deref().unwrap_or("-")
            )?;
        }
        Ok(())
    }
}

pub fn run(source: &mut Client, sink: &mut Client, work: &mut Client) -> Result<Outcome> {
    let columns = columns(source)?;
    work.batch_execute(&schema_sql(&columns))
        .context("creating schema verifier_work")?;

    let source_rows = copy(
        source,
        &format!("SELECT {} FROM {TABLE}", names(&columns)),
        work,
        "verifier_work.source",
    )?;
    // A JSON null is the absence of that side of the event.
    let events = copy(
        sink,
        &format!(
            "SELECT e.commit_lsn, e.event_index, e.event->>'op',
                    nullif(e.event->'before', 'null'), nullif(e.event->'after', 'null')
             FROM public.row_events e
             JOIN public.row_schemas s ON s.relation_oid = e.relation_oid AND s.version = e.schema_version
             WHERE s.schema_name || '.' || s.table_name = '{TABLE}'"
        ),
        work,
        "verifier_work.events",
    )?;
    info!(source_rows, events, "copied to the work database");

    let rebuilt_rows = i64::try_from(
        work.execute(&rebuild_sql(&columns), &[])
            .context("rebuilding the table from the events")?,
    )?;
    work.batch_execute(&compare_sql(&columns))
        .context("comparing")?;

    let mut outcome = Outcome {
        source_rows,
        events,
        rebuilt_rows,
        missing: 0,
        extra: 0,
        different: 0,
        examples: vec![],
    };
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
        "SELECT kind, source_row, rebuilt_row FROM (
           SELECT *, row_number() OVER (PARTITION BY kind ORDER BY source_row, rebuilt_row) AS n
           FROM verifier_work.differences) d
         WHERE n <= $1 ORDER BY kind, n",
        &[&EXAMPLES],
    )? {
        outcome.examples.push((row.get(0), row.get(1), row.get(2)));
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
            key,
        }
    }

    #[test]
    fn the_key_of_a_touch_is_the_whole_primary_key() {
        let columns = [
            column("tenant", "integer", true),
            column("\"order id\"", "bigint", true),
            column("note", "text", false),
        ];
        let sql = rebuild_sql(&columns);
        assert_eq!(
            sql.matches("ROW((r).tenant, (r).\"order id\")::text AS key")
                .count(),
            2
        );
        assert!(sql.contains(
            "ROW((after->>'tenant')::integer, (after->>'order id')::bigint, \
             (after->>'note')::text)::verifier_work.source AS r"
        ));
        assert!(compare_sql(&columns)
            .contains("ON s.tenant = r.tenant AND s.\"order id\" = r.\"order id\""));
        assert!(schema_sql(&columns).contains("(tenant integer, \"order id\" bigint, note text)"));
    }

    #[test]
    fn the_outcome_says_what_differs() {
        let mut outcome = Outcome {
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
            Some("(1,a)".into()),
            Some("(1,b)".into()),
        ));
        assert!(!outcome.matches());
        assert_eq!(
            outcome.to_string(),
            "state source_rows=2 events=3 rebuilt_rows=2 missing=0 extra=0 different=1\n\
             different source=(1,a) rebuilt=(1,b)\n"
        );
    }
}
