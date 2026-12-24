//! The record of snapshots (notes/v0.7-spec.md 3.7): one record per table in
//! `<prefix>.snapshots`, with the table's OID as key. The topic is compacted, so the newest
//! record of a table is what holds. A record is written in the Kafka transaction of the
//! events it speaks of.
use anyhow::{bail, Context, Result};
use cdc_core::{lsn, parse_lsn, Chunks, Lsn, Progress, TableId, TableProgress};
use serde_json::{json, Value};

/// The record of one table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Recorded {
    pub table: TableProgress,
    /// The position the sink had when the snapshot was asked for. The changes of the table
    /// between it and the snapshot are not delivered; a consumer that checks the topics
    /// needs it to tell them from the earlier ones, which were.
    pub requested: Option<Lsn>,
}

pub fn key(oid: u32) -> Vec<u8> {
    oid.to_string().into_bytes()
}

impl Recorded {
    pub fn to_bytes(&self) -> Vec<u8> {
        let progress = &self.table.progress;
        let state = match progress {
            Progress::Pending { .. } => "pending",
            Progress::Copying { .. } => "copying",
            Progress::Done { .. } => "done",
            Progress::Withdrawn { .. } => "withdrawn",
        };
        let chunks: Vec<[u32; 2]> = match progress {
            Progress::Copying { chunks, .. } => {
                chunks.ranges().iter().map(|&(a, b)| [a, b]).collect()
            }
            _ => vec![],
        };
        let numbered = progress.numbered();
        json!({
            "relation_oid": self.table.table.oid,
            "schema": self.table.table.schema,
            "table": self.table.table.name,
            "state": state,
            "snapshot_lsn": numbered.map(|(at, _)| lsn(at)),
            "chunks": chunks,
            "next_index": numbered.map(|(_, next)| next),
            "requested_lsn": self.requested.map(lsn),
        })
        .to_string()
        .into_bytes()
    }

    pub fn from_bytes(value: &[u8]) -> Result<Self> {
        let record: Value = serde_json::from_slice(value).context("not JSON")?;
        let text = |name: &str| record[name].as_str().with_context(|| name.to_owned());
        let position = |name: &str| -> Result<Option<Lsn>> {
            match &record[name] {
                Value::Null => Ok(None),
                Value::String(text) => Ok(Some(parse_lsn(text).context(name.to_owned())?)),
                other => bail!("{name}: {other}"),
            }
        };
        let table = TableId {
            oid: u32::try_from(record["relation_oid"].as_u64().context("relation_oid")?)?,
            schema: text("schema")?.to_owned(),
            name: text("table")?.to_owned(),
        };
        let next = match &record["next_index"] {
            Value::Null => None,
            other => Some(other.as_u64().context("next_index")?),
        };
        let mut ranges = vec![];
        for range in record["chunks"].as_array().context("chunks")? {
            let end = |i: usize| -> Result<u32> {
                Ok(u32::try_from(range[i].as_u64().context("chunks")?)?)
            };
            ranges.push((end(0)?, end(1)?));
        }
        let state = text("state")?;
        let progress = match (state, position("snapshot_lsn")?, next) {
            ("pending", None, None) => Progress::PENDING,
            ("pending", Some(at), Some(next)) => Progress::Pending {
                last: Some((at, next)),
            },
            ("copying", Some(at), Some(next_index)) => Progress::Copying {
                at,
                chunks: Chunks::from_ranges(ranges).context("chunks: not ranges in order")?,
                next_index,
            },
            ("done", Some(from), Some(next_index)) => Progress::Done { from, next_index },
            ("withdrawn", None, None) => Progress::Withdrawn { last: None },
            ("withdrawn", Some(at), Some(next)) => Progress::Withdrawn {
                last: Some((at, next)),
            },
            _ => bail!("state {state} with these numbers"),
        };
        Ok(Self {
            table: TableProgress { table, progress },
            requested: position("requested_lsn")?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_state_reads_back() {
        let table = TableId {
            oid: 16500,
            schema: "public".into(),
            name: "Odd \"name\"".into(),
        };
        let mut chunks = Chunks::default();
        for chunk in [0, 1, 2, 7] {
            chunks.insert(chunk);
        }
        let first = 1u64 << 32;
        for (progress, requested) in [
            (Progress::PENDING, Some(0)),
            (
                Progress::Pending {
                    last: Some((0x1_0000_0010, first + 9)),
                },
                Some(0x1_0000_0000),
            ),
            (
                Progress::Copying {
                    at: 0x20,
                    chunks,
                    next_index: first + 3,
                },
                Some(0x10),
            ),
            (
                Progress::Done {
                    from: 0x20,
                    next_index: first + 40,
                },
                None,
            ),
            (Progress::Withdrawn { last: None }, Some(0x30)),
        ] {
            let record = Recorded {
                table: TableProgress {
                    table: table.clone(),
                    progress,
                },
                requested,
            };
            assert_eq!(Recorded::from_bytes(&record.to_bytes()).unwrap(), record);
        }
        let done = Recorded {
            table: TableProgress {
                table,
                progress: Progress::Done {
                    from: 0x1_ACB110,
                    next_index: first + 2,
                },
            },
            requested: Some(0),
        };
        assert_eq!(
            String::from_utf8(done.to_bytes()).unwrap(),
            r#"{"chunks":[],"next_index":4294967298,"relation_oid":16500,"requested_lsn":"0/0","schema":"public","snapshot_lsn":"0/1ACB110","state":"done","table":"Odd \"name\""}"#
        );
        assert_eq!(key(16500), b"16500");
        for bad in [
            &br#"{}"#[..],
            br#"{"relation_oid":1,"schema":"s","table":"t","state":"done","snapshot_lsn":null,"chunks":[],"next_index":null,"requested_lsn":null}"#,
            br#"{"relation_oid":1,"schema":"s","table":"t","state":"copying","snapshot_lsn":"0/10","chunks":[[3,1]],"next_index":5,"requested_lsn":null}"#,
        ] {
            assert!(Recorded::from_bytes(bad).is_err());
        }
    }
}
