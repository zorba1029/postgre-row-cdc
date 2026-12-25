//! The position record: the one value of `<prefix>.checkpoint` that says where the sink
//! is, which source it belongs to and who holds it (notes/v0.6-spec.md 3.5).
use anyhow::{Context, Result};
use cdc_core::{lsn, parse_lsn, Lsn, SinkState, SourceId, TableProgress};
use serde_json::{json, Value};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Position {
    /// Every change that ends at or before it is committed in the topics.
    pub lsn: Lsn,
    /// The source the sink was set up for, as [`SourceId`] prints it, and its timeline.
    pub source: String,
    pub timeline: u32,
    /// The name of the pipeline that opened the sink last; "" before the first opening.
    pub owner: String,
    /// Counts the openings.
    pub generation: u64,
}

impl Position {
    /// The record of a sink that was set up and never opened.
    pub fn first(source: &SourceId, timeline: u32, lsn: Lsn) -> Self {
        Self {
            lsn,
            source: source.to_string(),
            timeline,
            owner: String::new(),
            generation: 0,
        }
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        json!({
            "lsn": lsn(self.lsn),
            "source": self.source,
            "timeline": self.timeline,
            "owner": self.owner,
            "generation": self.generation,
        })
        .to_string()
        .into_bytes()
    }

    pub fn from_bytes(value: &[u8]) -> Result<Self> {
        let record: Value = serde_json::from_slice(value).context("not JSON")?;
        let text = |name: &str| record[name].as_str().with_context(|| name.to_owned());
        Ok(Self {
            lsn: parse_lsn(text("lsn")?).context("lsn")?,
            source: text("source")?.to_owned(),
            timeline: u32::try_from(record["timeline"].as_u64().context("timeline")?)?,
            owner: text("owner")?.to_owned(),
            generation: record["generation"].as_u64().context("generation")?,
        })
    }

    /// What the start check compares with the source. `snapshots`: the record of
    /// snapshots, which has a topic of its own.
    pub fn state(&self, snapshots: Vec<TableProgress>) -> Result<SinkState> {
        // The system identifier is a number, so the first slash ends it.
        let (system, database) = self
            .source
            .split_once('/')
            .with_context(|| format!("source {:?} of the position record", self.source))?;
        Ok(SinkState::Initialised {
            source: SourceId::new(system, database),
            timeline: self.timeline,
            checkpoint: self.lsn,
            snapshots,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_position_record_reads_back() {
        let source = SourceId::new("7720768170288029729", "row/lab");
        let mut record = Position::first(&source, 3, 0x1_ACB110);
        assert_eq!(
            String::from_utf8(record.to_bytes()).unwrap(),
            r#"{"generation":0,"lsn":"0/1ACB110","owner":"","source":"7720768170288029729/row/lab","timeline":3}"#
        );
        record.owner = "18f3a-411".into();
        record.generation = 8;
        assert_eq!(Position::from_bytes(&record.to_bytes()).unwrap(), record);
        assert_eq!(
            record.state(vec![]).unwrap(),
            SinkState::Initialised {
                source,
                timeline: 3,
                checkpoint: 0x1_ACB110,
                snapshots: vec![],
            }
        );
        assert!(Position::from_bytes(b"{}").is_err());
        assert!(Position::from_bytes(br#"{"lsn":"x"}"#).is_err());
    }
}
