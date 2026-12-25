//! Journal comparison: what the load generator recorded against what the sink holds.
//!
//! The generator names every transaction in the column `origin` of its tables (a marker row
//! in `orders` first, then each row a statement writes: `r1.s2.t3` and `r1.s2.t3.n4`) and records in its journal how the
//! transaction ended. A transaction recorded as committed must be in the sink once; one
//! recorded as rolled back must have left nothing there, and neither may a statement inside
//! a savepoint that was rolled back. Where the journal says how many rows a statement wrote,
//! the sink must hold that many.
//!
//! This is the one comparison that does not lean on the server's logical decoding: the
//! journal is written by the client that sent the SQL. A transaction whose connection was
//! lost while it committed has an unknown outcome and is not judged.
//!
//! With a snapshot (notes/v0.7-spec.md 4) a transaction that committed before the snapshot
//! was made is not delivered as it happened: the sink holds the rows it left, as `READ`
//! events, and those only as far as nothing overwrote them since. `run` is told when the
//! journals are of such a load (`before`), and then takes a committed transaction whose
//! marker row no change delivered for one from before the snapshot: it need not be there,
//! and a statement of it may have left fewer rows than it wrote, not more. In both modes a
//! transaction is either in the snapshot or in the changes, never in both (`split`).
use crate::state::copy;
use anyhow::{Context, Result};
use postgres::Client;
use serde_json::Value;
use std::{
    fmt,
    fs::File,
    io::{BufRead, BufReader, Write},
    path::PathBuf,
};

const EXAMPLES: i64 = 5;

/// Rows written to the sink per `origin`, and how many of them a snapshot read; a DELETE has
/// no row after it and is not counted. Only the last snapshot of a table counts: one that
/// was given up left rows that are read again.
const SINK_ORIGINS: &str = "WITH last AS (
       SELECT DISTINCT ON (relation_oid) relation_oid, commit_lsn, event_index
       FROM public.row_events WHERE event->>'op' = 'SNAPSHOT_BEGIN'
       ORDER BY relation_oid, commit_lsn DESC, event_index DESC)
     SELECT e.event->'after'->>'origin', count(*), count(*) FILTER (WHERE e.event->>'op' = 'READ')
     FROM public.row_events e LEFT JOIN last l ON l.relation_oid = e.relation_oid
     WHERE e.event->'after'->>'origin' IS NOT NULL
       AND (e.event->>'op' <> 'READ' OR (e.commit_lsn, e.event_index) > (l.commit_lsn, l.event_index))
     GROUP BY 1";

/// `{before}` is `true` when the journals are of a load that ran before a snapshot.
const COMPARE: &str = r"
-- origin -> the transaction it names: the marker itself, or the marker and `.n<statement>`.
CREATE UNLOGGED TABLE verifier_work.journal_sink AS
SELECT origin, n, reads, regexp_replace(origin, '\.n\d+$', '') AS marker FROM verifier_work.sink_origins;
-- The transactions whose marker row a change delivered: they committed after the snapshot.
CREATE UNLOGGED TABLE verifier_work.journal_streamed AS
SELECT origin AS marker FROM verifier_work.journal_sink WHERE origin = marker AND n > reads;
CREATE UNLOGGED TABLE verifier_work.journal_differences AS
-- A committed transaction whose marker row is not in the sink, or is there more than once.
SELECT CASE WHEN s.n IS NULL THEN 'missing' ELSE 'duplicated' END AS kind, t.marker AS origin,
       1::bigint AS expected, coalesce(s.n, 0) AS found
FROM verifier_work.journal_transactions t LEFT JOIN verifier_work.journal_sink s ON s.origin = t.marker
WHERE t.outcome = 'committed' AND s.n IS DISTINCT FROM 1 AND (s.n IS NOT NULL OR NOT {before})
UNION ALL
-- Anything of a transaction that was rolled back.
SELECT 'rolled_back_present', s.origin, 0, s.n
FROM verifier_work.journal_sink s JOIN verifier_work.journal_transactions t USING (marker)
WHERE t.outcome = 'rolled_back'
UNION ALL
-- A statement of a committed transaction: nothing if its savepoint was rolled back,
-- otherwise as many rows as the server reported to the generator.
SELECT CASE WHEN st.undone THEN 'undone_present' ELSE 'statement_rows' END, st.origin,
       CASE WHEN st.undone THEN 0 ELSE st.rows END, coalesce(s.n, 0)
FROM verifier_work.journal_statements st
JOIN verifier_work.journal_transactions t USING (marker)
LEFT JOIN verifier_work.journal_sink s ON s.origin = st.origin
WHERE t.outcome = 'committed' AND st.n > 1
  AND CASE WHEN st.undone THEN s.n IS NOT NULL
           WHEN {before} AND NOT EXISTS (SELECT FROM verifier_work.journal_streamed d WHERE d.marker = t.marker)
             THEN st.writes AND st.rows IS NOT NULL AND st.rows < coalesce(s.n, 0)
           ELSE st.writes AND st.rows IS NOT NULL AND st.rows <> coalesce(s.n, 0) END
UNION ALL
-- A transaction of which a snapshot read rows and the changes delivered rows.
SELECT 'split', s.origin, 0, s.n
FROM verifier_work.journal_sink s
JOIN verifier_work.journal_transactions t USING (marker)
LEFT JOIN verifier_work.journal_sink m ON m.origin = s.marker
WHERE t.outcome = 'committed'
  AND (s.reads > 0 AND coalesce(m.n - m.reads, 0) > 0
       OR s.n > s.reads AND coalesce(m.reads, 0) > 0 AND m.n = m.reads)
UNION ALL
-- A transaction of one of the journal's runs that the journal does not know.
SELECT 'unrecorded', s.origin, 0, s.n
FROM verifier_work.journal_sink s
WHERE s.marker ~ '^r\d+\.s\d+\.t\d+$'
  AND split_part(s.marker, '.', 1) IN (SELECT DISTINCT split_part(marker, '.', 1) FROM verifier_work.journal_transactions)
  AND NOT EXISTS (SELECT FROM verifier_work.journal_transactions t WHERE t.marker = s.marker)";

pub struct Outcome {
    transactions: i64,
    committed: i64,
    rolled_back: i64,
    unknown: i64,
    /// Committed transactions taken for ones from before the snapshot.
    before: Option<i64>,
    /// `(kind, count)` for every kind, also those without a difference.
    differences: Vec<(&'static str, i64)>,
    examples: Vec<String>,
}

const KINDS: [&str; 7] = [
    "missing",
    "duplicated",
    "rolled_back_present",
    "undone_present",
    "statement_rows",
    "unrecorded",
    "split",
];

impl Outcome {
    pub fn matches(&self) -> bool {
        self.differences.iter().all(|(_, count)| *count == 0)
    }
}

impl fmt::Display for Outcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "journal transactions={} committed={} rolled_back={} unknown={}",
            self.transactions, self.committed, self.rolled_back, self.unknown
        )?;
        for (kind, count) in &self.differences {
            write!(f, " {kind}={count}")?;
        }
        if let Some(before) = self.before {
            write!(f, " before_snapshot={before}")?;
        }
        writeln!(f)?;
        for example in &self.examples {
            writeln!(f, "{example}")?;
        }
        Ok(())
    }
}

/// One line of the journal as rows of the two work tables, in COPY's text format. The
/// markers and kinds the generator writes contain nothing that needs escaping.
fn rows(line: &str, transactions: &mut String, statements: &mut String) -> Result<()> {
    let entry: Value = serde_json::from_str(line)?;
    // A transaction that touched no published table has no marker and nothing to compare.
    let Some(marker) = entry["marker"].as_str() else {
        return Ok(());
    };
    let outcome = entry["outcome"].as_str().context("no outcome")?;
    transactions.push_str(&format!("{marker}\t{outcome}\n"));
    for statement in entry["statements"].as_array().context("no statements")? {
        let n = statement["n"].as_u64().context("statement without n")?;
        let kind = statement["kind"]
            .as_str()
            .context("statement without kind")?;
        let undone = statement["undone"].as_bool().unwrap_or(false);
        let rows = statement["rows"]
            .as_u64()
            .map_or_else(|| "\\N".to_string(), |rows| rows.to_string());
        // A DELETE or TRUNCATE leaves no row that could carry the statement's name.
        let writes = !kind.starts_with("delete") && !kind.starts_with("truncate");
        let origin = if n == 1 {
            marker.to_string()
        } else {
            format!("{marker}.n{n}")
        };
        statements.push_str(&format!(
            "{marker}\t{n}\t{origin}\t{undone}\t{writes}\t{rows}\n"
        ));
    }
    Ok(())
}

pub fn run(
    files: &[PathBuf],
    before: bool,
    sink: &mut Client,
    work: &mut Client,
) -> Result<Outcome> {
    work.batch_execute(
        "CREATE SCHEMA IF NOT EXISTS verifier_work;
         DROP TABLE IF EXISTS verifier_work.journal_transactions, verifier_work.journal_statements,
           verifier_work.sink_origins, verifier_work.journal_sink, verifier_work.journal_differences,
           verifier_work.journal_streamed;
         CREATE UNLOGGED TABLE verifier_work.journal_transactions (marker text PRIMARY KEY, outcome text NOT NULL);
         CREATE UNLOGGED TABLE verifier_work.journal_statements (
           marker text NOT NULL, n integer NOT NULL, origin text NOT NULL, undone boolean NOT NULL,
           writes boolean NOT NULL, rows bigint);
         CREATE UNLOGGED TABLE verifier_work.sink_origins (
           origin text NOT NULL, n bigint NOT NULL, reads bigint NOT NULL)",
    )
    .context("creating the work tables")?;
    let (mut transactions, mut statements) = (String::new(), String::new());
    for path in files {
        let file = File::open(path).with_context(|| format!("journal {}", path.display()))?;
        for (number, line) in BufReader::new(file).lines().enumerate() {
            rows(&line?, &mut transactions, &mut statements)
                .with_context(|| format!("{} line {}", path.display(), number + 1))?;
        }
    }
    for (table, data) in [
        ("journal_transactions", &transactions),
        ("journal_statements", &statements),
    ] {
        let mut writer = work.copy_in(&format!("COPY verifier_work.{table} FROM STDIN"))?;
        writer.write_all(data.as_bytes())?;
        writer
            .finish()
            .with_context(|| format!("storing {table}"))?;
    }
    copy(sink, SINK_ORIGINS, work, "verifier_work.sink_origins")?;
    work.batch_execute(&COMPARE.replace("{before}", &before.to_string()))
        .context("comparing")?;
    let before = match before {
        false => None,
        true => Some(
            work.query_one(
                "SELECT count(*) FROM verifier_work.journal_transactions t
                 WHERE t.outcome = 'committed' AND NOT EXISTS (
                   SELECT FROM verifier_work.journal_streamed d WHERE d.marker = t.marker)",
                &[],
            )?
            .get(0),
        ),
    };

    let counts = work.query_one(
        "SELECT count(*), count(*) FILTER (WHERE outcome = 'committed'),
                count(*) FILTER (WHERE outcome = 'rolled_back'),
                count(*) FILTER (WHERE outcome = 'unknown')
         FROM verifier_work.journal_transactions",
        &[],
    )?;
    let mut differences = vec![];
    for kind in KINDS {
        let count: i64 = work
            .query_one(
                "SELECT count(*) FROM verifier_work.journal_differences WHERE kind = $1",
                &[&kind],
            )?
            .get(0);
        differences.push((kind, count));
    }
    let mut examples = vec![];
    for row in work.query(
        "SELECT format('%s origin=%s expected_rows=%s found_rows=%s', kind, origin, expected, found)
         FROM (SELECT *, row_number() OVER (PARTITION BY kind ORDER BY origin) AS place
               FROM verifier_work.journal_differences) d
         WHERE place <= $1 ORDER BY kind, place",
        &[&EXAMPLES],
    )? {
        examples.push(row.get(0));
    }
    Ok(Outcome {
        transactions: counts.get(0),
        committed: counts.get(1),
        rolled_back: counts.get(2),
        unknown: counts.get(3),
        before,
        differences,
        examples,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_journal_line_becomes_one_transaction_and_its_statements() {
        let (mut transactions, mut statements) = (String::new(), String::new());
        rows(
            r#"{"error":null,"marker":"r1.s2.t3","outcome":"committed","planned":"Commit","run":1,
                "seq":3,"session":2,"statements":[
                {"kind":"marker","n":1,"rows":1,"undone":false},
                {"kind":"insert","n":2,"rows":3,"undone":true},
                {"kind":"delete_hot","n":3,"rows":0,"undone":false},
                {"kind":"update","n":4,"rows":null,"undone":false}]}"#,
            &mut transactions,
            &mut statements,
        )
        .unwrap();
        assert_eq!(transactions, "r1.s2.t3\tcommitted\n");
        assert_eq!(
            statements,
            "r1.s2.t3\t1\tr1.s2.t3\tfalse\ttrue\t1\n\
             r1.s2.t3\t2\tr1.s2.t3.n2\ttrue\ttrue\t3\n\
             r1.s2.t3\t3\tr1.s2.t3.n3\tfalse\tfalse\t0\n\
             r1.s2.t3\t4\tr1.s2.t3.n4\tfalse\ttrue\t\\N\n"
        );
    }

    #[test]
    fn a_transaction_outside_the_publication_is_left_out() {
        let (mut transactions, mut statements) = (String::new(), String::new());
        rows(
            r#"{"marker":null,"outcome":"committed","statements":[{"kind":"unpublished","n":1,"rows":1,"undone":false}]}"#,
            &mut transactions,
            &mut statements,
        )
        .unwrap();
        assert!(transactions.is_empty() && statements.is_empty());
        assert!(rows("not json", &mut transactions, &mut statements).is_err());
    }

    #[test]
    fn the_outcome_lists_every_kind() {
        let mut outcome = Outcome {
            transactions: 3,
            committed: 2,
            rolled_back: 1,
            unknown: 0,
            before: None,
            differences: KINDS.iter().map(|kind| (*kind, 0)).collect(),
            examples: vec![],
        };
        assert!(outcome.matches());
        assert_eq!(
            outcome.to_string(),
            "journal transactions=3 committed=2 rolled_back=1 unknown=0 missing=0 duplicated=0 \
             rolled_back_present=0 undone_present=0 statement_rows=0 unrecorded=0 split=0\n"
        );
        outcome.before = Some(2);
        assert!(outcome
            .to_string()
            .ends_with(" split=0 before_snapshot=2\n"));
        outcome.differences[2].1 = 1;
        assert!(!outcome.matches());
    }
}
