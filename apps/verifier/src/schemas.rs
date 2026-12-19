//! The record of the tables' schemas in the sink (notes/v0.5-spec.md 3.4, 3.10): an event
//! does not carry its table's columns, it points to a version of the schema, so the record
//! is part of what was delivered.
//!
//! - The versions of a table are numbered 1, 2, 3 and each differs from the one before it:
//!   a restart, after which the source sends the schema again, must not have made a version.
//! - Every event points to a recorded version and has the columns of that version: all of
//!   them in the new row (or named as not delivered), none that the version does not have.
//! - The newest version of a published table is what the source's catalog says now. Writes
//!   are assumed to have stopped, with no change of a schema after the last change of a row.
use crate::events::PUBLICATION;
use anyhow::{Context, Result};
use postgres::Client;
use serde_json::{json, Value};
use std::{collections::HashMap, fmt};

const EXAMPLES: i64 = 5;

/// What makes a version: the table's name, its identity, and of each column the name, the
/// type and whether it is part of the identity. The name of the type is left out, as the
/// pipeline leaves it out when it decides whether a schema is new.
const CONTENT: &str = "jsonb_build_array(schema_name, table_name, replica_identity,
       (SELECT jsonb_agg(c - 'type' ORDER BY n) FROM jsonb_array_elements(columns) WITH ORDINALITY AS t(c, n)))";

pub struct Outcome {
    tables: i64,
    versions: i64,
    events: i64,
    /// A version equal to the one before it.
    repeated: i64,
    /// A table whose versions are not 1, 2, 3, ... without a gap.
    gaps: i64,
    /// Events that point to a version that is not recorded.
    unrecorded: i64,
    /// Events whose columns are not those of their version.
    stray: i64,
    /// Published tables whose newest version is not what the catalog says.
    stale: i64,
    examples: Vec<String>,
}

impl Outcome {
    pub fn matches(&self) -> bool {
        self.repeated + self.gaps + self.unrecorded + self.stray + self.stale == 0
    }
}

impl fmt::Display for Outcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "schemas tables={} versions={} events={} repeated={} gaps={} unrecorded={} stray={} stale={}",
            self.tables,
            self.versions,
            self.events,
            self.repeated,
            self.gaps,
            self.unrecorded,
            self.stray,
            self.stale
        )?;
        for example in &self.examples {
            writeln!(f, "{example}")?;
        }
        Ok(())
    }
}

/// The tables of the publication as a schema version would describe them, by their OID.
/// The marks of the key columns follow what the server sends: the primary key, the columns
/// of the identity index, every column when the identity is the whole row, none otherwise.
fn catalog(source: &mut Client) -> Result<HashMap<u32, Value>> {
    let mut tables = HashMap::new();
    for row in source.query(
        "SELECT c.oid, n.nspname::text, c.relname::text, c.relreplident::text,
                (SELECT jsonb_agg(jsonb_build_object(
                          'name', a.attname, 'type_oid', a.atttypid::int8, 'type_mod', a.atttypmod,
                          'key', CASE c.relreplident
                                   WHEN 'f' THEN true
                                   WHEN 'n' THEN false
                                   ELSE EXISTS (SELECT FROM pg_index i
                                                WHERE i.indrelid = c.oid AND a.attnum = ANY (i.indkey)
                                                  AND CASE c.relreplident WHEN 'i' THEN i.indisreplident
                                                                          ELSE i.indisprimary END)
                                 END) ORDER BY a.attnum)::text
                 FROM pg_attribute a
                 WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped)
         FROM pg_publication_tables p
         JOIN pg_namespace n ON n.nspname = p.schemaname
         JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = p.tablename
         WHERE p.pubname = $1",
        &[&PUBLICATION],
    )? {
        let columns: Value =
            serde_json::from_str(row.get::<_, Option<&str>>(4).unwrap_or("[]"))?;
        let (schema, table, identity): (String, String, String) =
            (row.get(1), row.get(2), row.get(3));
        tables.insert(row.get(0), json!([schema, table, identity, columns]));
    }
    Ok(tables)
}

pub fn run(source: &mut Client, sink: &mut Client) -> Result<Outcome> {
    let mut examples = vec![];
    let counts = sink.query_one(
        "SELECT (SELECT count(DISTINCT relation_oid) FROM public.row_schemas),
                (SELECT count(*) FROM public.row_schemas),
                (SELECT count(*) FROM public.row_events)",
        &[],
    )?;

    let repeated = sink.query(
        &format!(
            "SELECT format('repeated table=%s.%s version=%s', schema_name, table_name, version)
             FROM (SELECT *, {CONTENT} AS content,
                          lag({CONTENT}) OVER (PARTITION BY relation_oid ORDER BY version) AS earlier
                   FROM public.row_schemas) v
             WHERE content = earlier ORDER BY relation_oid, version"
        ),
        &[],
    )?;
    let gaps = sink.query(
        "SELECT format('gaps table=%s versions=%s', relation_oid::regclass, array_agg(version ORDER BY version))
         FROM public.row_schemas GROUP BY relation_oid
         HAVING min(version) <> 1 OR max(version) <> count(*) ORDER BY relation_oid",
        &[],
    )?;
    let unrecorded: i64 = sink
        .query_one(
            "SELECT count(*) FROM public.row_events e
             WHERE NOT EXISTS (SELECT FROM public.row_schemas s
                               WHERE s.relation_oid = e.relation_oid AND s.version = e.schema_version)",
            &[],
        )?
        .get(0);
    // The columns of the new row and those named as not delivered are the version's, all
    // of them; the old row and the key have none that the version lacks.
    let stray = sink
        .query(
            "WITH versions AS (
               SELECT relation_oid, version, schema_name, table_name,
                      ARRAY(SELECT c->>'name' FROM jsonb_array_elements(columns) c ORDER BY 1) AS names
               FROM public.row_schemas),
             odd AS (
               SELECT e.commit_lsn, e.event_index, v.schema_name, v.table_name, v.version
               FROM public.row_events e JOIN versions v
                 ON v.relation_oid = e.relation_oid AND v.version = e.schema_version
               WHERE (jsonb_typeof(e.event->'after') = 'object' AND v.names <> ARRAY(
                        SELECT jsonb_object_keys(e.event->'after')
                        UNION ALL
                        SELECT jsonb_array_elements_text(coalesce(e.event->'unchanged', '[]'))
                        ORDER BY 1))
                  OR (jsonb_typeof(e.event->'before') = 'object'
                      AND NOT ARRAY(SELECT jsonb_object_keys(e.event->'before')) <@ v.names)
                  OR (jsonb_typeof(e.event->'key') = 'object'
                      AND NOT ARRAY(SELECT jsonb_object_keys(e.event->'key')) <@ v.names))
             SELECT (SELECT count(*) FROM odd),
                    format('stray event=%s#%s table=%s.%s version=%s',
                           commit_lsn, event_index, schema_name, table_name, version)
             FROM (SELECT * FROM odd ORDER BY commit_lsn, event_index LIMIT $1) shown",
            &[&EXAMPLES],
        )
        .context("comparing the events with their schema versions")?;
    let strays: i64 = stray.first().map_or(0, |row| row.get(0));

    let catalog = catalog(source)?;
    let mut stale = 0;
    for row in sink.query(
        &format!(
            "SELECT DISTINCT ON (relation_oid) relation_oid, version, ({CONTENT})::text
             FROM public.row_schemas ORDER BY relation_oid, version DESC"
        ),
        &[],
    )? {
        let (oid, version): (u32, i32) = (row.get(0), row.get(1));
        let recorded: Value = serde_json::from_str(row.get(2))?;
        // A table that is not published any more, or is gone, has nothing to compare with.
        if let Some(now) = catalog.get(&oid) {
            if *now != recorded {
                stale += 1;
                if (examples.len() as i64) < EXAMPLES {
                    examples.push(format!(
                        "stale table={}.{} version={version} recorded={recorded} catalog={now}",
                        now[0].as_str().unwrap_or("?"),
                        now[1].as_str().unwrap_or("?")
                    ));
                }
            }
        }
    }
    for rows in [&repeated, &gaps] {
        examples.extend(
            rows.iter()
                .take(EXAMPLES as usize)
                .map(|row| row.get::<_, String>(0)),
        );
    }
    examples.extend(stray.iter().map(|row| row.get::<_, String>(1)));
    Ok(Outcome {
        tables: counts.get(0),
        versions: counts.get(1),
        events: counts.get(2),
        repeated: repeated.len() as i64,
        gaps: gaps.len() as i64,
        unrecorded,
        stray: strays,
        stale,
        examples,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_outcome_names_every_kind_of_fault() {
        let outcome = |at: usize| {
            let mut counts = [0i64; 5];
            if at < 5 {
                counts[at] = 1;
            }
            Outcome {
                tables: 2,
                versions: 3,
                events: 10,
                repeated: counts[0],
                gaps: counts[1],
                unrecorded: counts[2],
                stray: counts[3],
                stale: counts[4],
                examples: vec![],
            }
        };
        assert!(outcome(9).matches());
        assert_eq!(
            outcome(9).to_string(),
            "schemas tables=2 versions=3 events=10 repeated=0 gaps=0 unrecorded=0 stray=0 stale=0\n"
        );
        for at in 0..5 {
            assert!(!outcome(at).matches());
        }
    }
}
