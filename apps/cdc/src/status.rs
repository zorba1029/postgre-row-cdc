//! `cdc status`: what the source and the sink say, whether or not a pipeline is running
//! (notes/v0.8-spec.md 3.4). It only reads, and opens no sink: a running pipeline is left
//! alone.
//!
//! One line a thing on stdout, `kind field=value ...`; the last one is `status result=ok`
//! or `status result=attention`, and each reason for attention has a line of its own before
//! it.
use crate::kafka;
use anyhow::{Context, Result};
use cdc_core::{lsn, parse_lsn, Progress};
use postgres::Client;
use std::{collections::BTreeMap, sync::Arc};

/// What is shown: the kind of thing, and its fields in order.
type Line = (&'static str, Vec<(&'static str, String)>);

#[derive(Default)]
struct Report {
    lines: Vec<Line>,
    attention: Vec<String>,
}

impl Report {
    fn line(&mut self, kind: &'static str, fields: Vec<(&'static str, String)>) {
        self.lines.push((kind, fields));
    }

    fn attention(&mut self, reason: impl Into<String>) {
        self.attention.push(reason.into());
    }
}

/// What the sink holds, whichever kind it is.
struct SinkSide {
    kind: &'static str,
    /// `None`: not initialised.
    home: Option<Home>,
    /// By the table's OID: state, the position of its snapshot, and the name it had.
    snapshots: BTreeMap<u32, (String, Option<u64>, String)>,
    /// By the table's OID: schema versions, and those first used at or after a position.
    /// `None`: this sink's versions are not read here.
    versions: Option<BTreeMap<u32, Vec<u64>>>,
}

struct Home {
    source: String,
    timeline: u32,
    position: u64,
    owner: String,
    generation: u64,
    /// The form of the events, of a Kafka sink.
    format: Option<String>,
}

fn postgres_sink(url: &str) -> Result<SinkSide> {
    let mut db = pg_connect::client(url).context("connecting to the sink")?;
    let mut side = SinkSide {
        kind: "postgres",
        home: None,
        snapshots: BTreeMap::new(),
        versions: Some(BTreeMap::new()),
    };
    let exists = db
        .query_one(
            "SELECT to_regclass('public.row_checkpoint') IS NOT NULL",
            &[],
        )?
        .get::<_, bool>(0);
    if !exists {
        return Ok(side);
    }
    sink_other_slot(&mut db)?;
    let home = db.query_opt(
        "SELECT system_identifier || '/' || database, timeline, end_lsn::text, owner, generation
         FROM public.row_checkpoint WHERE slot_name=$1",
        &[&cdc_core::slot()],
    )?;
    let Some(home) = home else {
        return Ok(side);
    };
    side.home = Some(Home {
        source: home.get(0),
        timeline: home.get::<_, i32>(1) as u32,
        position: parse_lsn(home.get(2)).context("the sink's position")?,
        owner: home.get(3),
        generation: home.get::<_, i64>(4) as u64,
        format: None,
    });
    for row in db.query(
        "SELECT relation_oid, state, snapshot_lsn::text, schema_name || '.' || table_name
         FROM public.row_snapshots",
        &[],
    )? {
        let at = row
            .get::<_, Option<String>>(2)
            .and_then(|at| parse_lsn(&at));
        side.snapshots
            .insert(row.get(0), (row.get(1), at, row.get(3)));
    }
    let versions = side.versions.as_mut().expect("set above");
    for row in db.query(
        "SELECT relation_oid, first_commit_lsn::text FROM public.row_schemas ORDER BY 1, version",
        &[],
    )? {
        let first = parse_lsn(row.get(1)).context("a schema version's position")?;
        versions.entry(row.get(0)).or_default().push(first);
    }
    Ok(side)
}

/// As the pipeline refuses it (`sink_postgres::other_slot`).
fn sink_other_slot(db: &mut Client) -> Result<()> {
    let other = db.query_opt(
        "SELECT slot_name FROM public.row_checkpoint WHERE slot_name<>$1 LIMIT 1",
        &[&cdc_core::slot()],
    )?;
    if let Some(row) = other {
        anyhow::bail!(
            "the sink holds the position of the replication slot {}, and this pipeline's slot \
             is {}: a sink belongs to one slot",
            row.get::<_, String>(0),
            cdc_core::slot()
        );
    }
    Ok(())
}

fn kafka_sink(url: &str) -> Result<SinkSide> {
    let config = Arc::new(kafka::config(url)?);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let (found, recorded) = runtime.block_on(async {
        tokio::join!(
            sink_kafka::stored(config.clone()),
            sink_kafka::snapshots(config.clone())
        )
    });
    let mut side = SinkSide {
        kind: "kafka",
        home: None,
        snapshots: BTreeMap::new(),
        versions: None,
    };
    let Some(position) = found? else {
        return Ok(side);
    };
    side.home = Some(Home {
        source: position.source,
        timeline: position.timeline,
        position: position.lsn,
        owner: position.owner,
        generation: position.generation,
        format: Some(position.format),
    });
    for record in recorded? {
        let table = record.table;
        let (state, at) = match table.progress {
            Progress::Pending { .. } => ("pending", None),
            Progress::Copying { at, .. } => ("copying", Some(at)),
            Progress::Done { from, .. } => ("done", Some(from)),
            Progress::Withdrawn { .. } => ("withdrawn", None),
        };
        let name = table.table.to_string();
        side.snapshots
            .insert(table.table.oid, (state.to_owned(), at, name));
    }
    Ok(side)
}

fn gather(source_url: &str, sink_url: &str, max_lag: Option<u64>) -> Result<Report> {
    let mut report = Report::default();
    let (slot, publication) = (cdc_core::slot(), cdc_core::publication());
    let mut source = pg_connect::client(source_url).context("connecting to the source")?;
    let home = source.query_one(
        &format!(
            "SELECT (SELECT system_identifier::text FROM pg_control_system()) || '/' || current_database(),
                    {}, pg_current_wal_lsn()::text, current_setting('server_version')",
            source_postgres::TIMELINE
        ),
        &[],
    )?;
    let (id, timeline): (String, i32) = (home.get(0), home.get(1));
    let wal_end = parse_lsn(home.get(2)).context("the end of the WAL")?;
    report.line(
        "source",
        vec![
            ("id", id.clone()),
            ("timeline", timeline.to_string()),
            ("wal_end", lsn(wal_end).to_string()),
            ("version", home.get::<_, String>(3).replace(' ', "_")),
        ],
    );

    // The slot.
    let found = source.query_opt(
        "SELECT coalesce(wal_status, ''), active, coalesce(active_pid, 0),
                confirmed_flush_lsn::text, (pg_current_wal_lsn() - restart_lsn)::int8
         FROM pg_replication_slots WHERE slot_name=$1",
        &[&slot],
    )?;
    let mut fields = vec![
        ("name", slot.to_owned()),
        ("exists", found.is_some().to_string()),
    ];
    let mut slot_active = false;
    if let Some(row) = &found {
        let status: String = row.get(0);
        slot_active = row.get(1);
        fields.extend([
            ("wal_status", status.clone()),
            ("active", slot_active.to_string()),
            ("active_pid", row.get::<_, i32>(2).to_string()),
            (
                "confirmed",
                row.get::<_, Option<String>>(3)
                    .unwrap_or_else(|| "-".into()),
            ),
            (
                "retained_bytes",
                row.get::<_, Option<i64>>(4).unwrap_or(0).to_string(),
            ),
        ]);
        if status == "lost" {
            report.attention(format!(
                "the slot {slot} was invalidated (wal_status=lost): the server removed WAL it \
                 still needed, and the changes after the sink's position are gone"
            ));
        } else if status == "unreserved" {
            report.attention(format!(
                "the slot {slot} is about to lose WAL (wal_status=unreserved)"
            ));
        }
        if !slot_active {
            report.attention(format!(
                "no pipeline reads the slot {slot}: the source keeps its WAL until one does"
            ));
        }
    }
    report.line("slot", fields);

    // The publication and its tables.
    let published = source.query_opt(
        "SELECT concat_ws(',', CASE WHEN pubinsert THEN 'insert' END,
                  CASE WHEN pubupdate THEN 'update' END, CASE WHEN pubdelete THEN 'delete' END,
                  CASE WHEN pubtruncate THEN 'truncate' END)
         FROM pg_publication WHERE pubname=$1",
        &[&publication],
    )?;
    let tables = source.query(
        "SELECT c.oid, n.nspname || '.' || c.relname, has_table_privilege(c.oid, 'SELECT'),
                c.relkind::text
         FROM pg_publication_tables t
         JOIN pg_namespace n ON n.nspname = t.schemaname
         JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = t.tablename
         WHERE t.pubname=$1 ORDER BY 2",
        &[&publication],
    )?;
    // What a snapshot of the publication is refused for (notes/v0.7-spec.md 3.1).
    if published.is_some() {
        let limited = source.query_one(
            "SELECT count(*) FILTER (WHERE r.prqual IS NOT NULL),
                    count(*) FILTER (WHERE r.prattrs IS NOT NULL)
             FROM pg_publication_rel r JOIN pg_publication p ON p.oid = r.prpubid
             WHERE p.pubname=$1",
            &[&publication],
        )?;
        let (filters, lists): (i64, i64) = (limited.get(0), limited.get(1));
        if filters > 0 {
            report.attention(format!(
                "the publication {publication} has a row filter on {filters} table(s): a \
                 snapshot of it is refused"
            ));
        }
        if lists > 0 {
            report.attention(format!(
                "the publication {publication} has a column list on {lists} table(s): a \
                 snapshot of it is refused"
            ));
        }
    }
    match &published {
        None => report.attention(format!(
            "the publication {publication} does not exist on the source"
        )),
        Some(row) => {
            let publishes: String = row.get(0);
            for operation in ["insert", "update", "delete"] {
                if !publishes.split(',').any(|p| p == operation) {
                    report.attention(format!(
                        "the publication {publication} does not publish {operation}"
                    ));
                }
            }
            report.line(
                "publication",
                vec![
                    ("name", publication.to_owned()),
                    ("publishes", publishes),
                    ("tables", tables.len().to_string()),
                ],
            );
        }
    }

    // The sink.
    let side = match sink_url.starts_with(sink_kafka::SCHEME) {
        true => kafka_sink(sink_url)?,
        false => postgres_sink(sink_url)?,
    };
    let mut fields = vec![
        ("type", side.kind.to_owned()),
        ("initialised", side.home.is_some().to_string()),
    ];
    match &side.home {
        None => report.attention("the sink is not initialised (`cdc setup sink`)"),
        Some(home) => {
            let same = home.source == id && home.timeline == timeline as u32;
            fields.extend([
                ("source", home.source.clone()),
                ("timeline", home.timeline.to_string()),
                ("position", lsn(home.position).to_string()),
            ]);
            fields.extend(home.format.clone().map(|format| ("format", format)));
            fields.extend([
                (
                    "owner",
                    match home.owner.as_str() {
                        "" => "-".to_owned(),
                        owner => owner.to_owned(),
                    },
                ),
                ("generation", home.generation.to_string()),
            ]);
            if !same {
                report.attention(format!(
                    "the sink belongs to another source or timeline ({}, timeline {}) than the \
                     one that was asked ({id}, timeline {timeline})",
                    home.source, home.timeline
                ));
            }
            if found.is_none() && home.position == 0 {
                report.attention(
                    "no pipeline has started on this sink: the first start creates the slot",
                );
            }
            if found.is_none() && home.position != 0 {
                report.attention(format!(
                    "the sink has a position and the slot {slot} does not exist: changes after \
                     that position cannot be delivered"
                ));
            }
        }
    }
    report.line("sink", fields);

    // How far behind the sink is.
    if let Some(home) = side.home.as_ref().filter(|home| home.position != 0) {
        let behind = wal_end.saturating_sub(home.position);
        report.line("lag", vec![("bytes", behind.to_string())]);
        if max_lag.is_some_and(|most| behind > most) {
            report.attention(format!(
                "the sink is {behind} bytes of WAL behind the source (more than {})",
                max_lag.unwrap_or_default()
            ));
        }
    }

    // The tables: of the publication, and those the sink has a snapshot of.
    let mut names: BTreeMap<u32, (String, Option<bool>)> = BTreeMap::new();
    for row in &tables {
        names.insert(row.get(0), (row.get(1), Some(row.get(2))));
        if row.get::<_, String>(3) != "r" {
            report.attention(format!(
                "{} is not a plain table: a snapshot of the publication is refused",
                row.get::<_, String>(1)
            ));
        }
    }
    for (oid, (_, _, name)) in &side.snapshots {
        names.entry(*oid).or_insert_with(|| (name.clone(), None));
    }
    let mut unfinished = 0;
    for (oid, (name, readable)) in &names {
        let mut fields = vec![
            ("name", name.clone()),
            ("published", readable.is_some().to_string()),
        ];
        if let Some(readable) = readable {
            fields.push(("select", readable.to_string()));
            if !readable {
                report.attention(format!(
                    "the pipeline's role may not read {name}: a snapshot of it fails"
                ));
            }
        }
        let snapshot = side.snapshots.get(oid);
        let (state, at) = match snapshot {
            Some((state, at, _)) => (state.as_str(), *at),
            None => ("none", None),
        };
        fields.push(("snapshot", state.to_owned()));
        if let Some(at) = at {
            fields.push(("snapshot_lsn", lsn(at).to_string()));
        }
        if matches!(state, "pending" | "copying") {
            unfinished += 1;
            if readable.is_none() {
                report.attention(format!(
                    "a snapshot of {name} is asked for and the publication does not have the \
                     table: the next start withdraws the request"
                ));
            }
        }
        // What tells whether the events still give the table's rows: versions made after
        // its last snapshot. Which kind of change made them is not known here.
        if let Some(versions) = side.versions.as_ref().and_then(|v| v.get(oid)) {
            fields.push(("schema_versions", versions.len().to_string()));
            let since = versions
                .iter()
                .skip(1)
                .filter(|first| at.is_none_or(|at| **first >= at))
                .count();
            fields.push(("versions_since_snapshot", since.to_string()));
        }
        report.line("table", fields);
    }
    if unfinished > 0 && !slot_active {
        report.attention(format!(
            "{unfinished} table(s) wait for a snapshot and no pipeline is running: the next \
             one that is started reads them"
        ));
    }
    Ok(report)
}

/// Prints the report. `Ok(true)`: nothing needs attention.
pub fn run(source_url: &str, sink_url: &str, json: bool, max_lag: Option<u64>) -> Result<bool> {
    let report = gather(source_url, sink_url, max_lag)?;
    let fine = report.attention.is_empty();
    let result = match fine {
        true => "ok",
        false => "attention",
    };
    if json {
        let lines: Vec<serde_json::Value> = report
            .lines
            .iter()
            .map(|(kind, fields)| {
                let mut object = serde_json::Map::new();
                object.insert("kind".into(), (*kind).into());
                for (name, value) in fields {
                    object.insert((*name).into(), value.clone().into());
                }
                object.into()
            })
            .collect();
        let whole = serde_json::json!({
            "result": result,
            "attention": report.attention,
            "items": lines,
        });
        println!("{whole}");
        return Ok(fine);
    }
    for (kind, fields) in &report.lines {
        let fields: Vec<String> = fields
            .iter()
            .map(|(name, value)| format!("{name}={value}"))
            .collect();
        println!("{kind} {}", fields.join(" "));
    }
    for reason in &report.attention {
        println!("attention {reason}");
    }
    println!("status result={result}");
    Ok(fine)
}
