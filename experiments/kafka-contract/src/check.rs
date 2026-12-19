//! Reads the event topic the way a consumer would and compares it with what the generator
//! must have produced. It uses none of the sink's code paths for writing.
use crate::{
    config::Config,
    generator::{relation, Shape},
    sink::read_all,
};
use cdc_core::{lsn, parse_lsn, Error, Lsn, Old, Op};
use rdkafka::message::{Headers, Message};
use std::{
    collections::hash_map::DefaultHasher,
    hash::{Hash, Hasher},
};

fn hash(bytes: &[u8]) -> u64 {
    let mut hasher = DefaultHasher::new();
    bytes.hash(&mut hasher);
    hasher.finish()
}

/// What one way of reading the topic shows.
#[derive(Debug, Default)]
pub struct View {
    pub total: u64,
    /// Different event keys `(commit_lsn, index)`.
    pub distinct: u64,
    /// Messages whose key was seen before.
    pub duplicates: u64,
    /// Messages whose key the generator never produces, or without a key.
    pub unexpected: u64,
    /// Messages whose content or partition is not the one of their key.
    pub differing: u64,
    /// First arrivals of a key that come after a later key in the same partition.
    pub disorder: u64,
    /// Events missing before the last one seen in their partition.
    pub holes: u64,
    /// The events seen are the first ones of the whole stream, with nothing left out.
    pub global_prefix: bool,
    /// Events of transactions ending at or before the given position that were not seen.
    pub missing: u64,
}

impl View {
    pub fn line(&self, name: &str) -> String {
        format!(
            "view={name} total={} distinct={} duplicates={} unexpected={} differing={} \
             disorder={} holes={} global_prefix={} missing={}",
            self.total,
            self.distinct,
            self.duplicates,
            self.unexpected,
            self.differing,
            self.disorder,
            self.holes,
            self.global_prefix,
            self.missing
        )
    }

    /// Exactly the events of the generator, once each, in order.
    pub fn exact(&self, shape: &Shape) -> bool {
        self.total == shape.events() && self.duplicates == 0 && self.sound(shape)
    }

    /// Every event of the generator at least once; repeated ones equal to the first.
    pub fn sound(&self, shape: &Shape) -> bool {
        self.distinct == shape.events()
            && self.unexpected == 0
            && self.differing == 0
            && self.disorder == 0
            && self.holes == 0
            && self.missing == 0
    }
}

/// Reads the event topic. `until`: the position up to which nothing may be missing.
pub fn view(
    config: &Config,
    shape: &Shape,
    committed_only: bool,
    until: Lsn,
) -> Result<View, Error> {
    let relation = relation();
    let partitions = config.partitions as u64;
    let mut out = View::default();
    // Per ordinal: seen. Per partition: the last ordinal that arrived for the first time.
    let mut seen = vec![false; shape.events() as usize];
    let mut newest: Vec<Option<u64>> = vec![None; partitions as usize];
    let found = read_all(config, &config.topic, committed_only, |message| {
        out.total += 1;
        let header = |name: &str| {
            let headers = message.headers()?;
            let value = headers.iter().find(|h| h.key == name)?.value?;
            std::str::from_utf8(value).ok()
        };
        let key = header("lsn").and_then(parse_lsn).zip(
            header("idx")
                .and_then(|idx| idx.parse::<u64>().ok())
                .filter(|idx| *idx < shape.rows),
        );
        let Some((transaction, row)) =
            key.and_then(|(lsn, row)| Some((shape.transaction_of(lsn)?, row)))
        else {
            out.unexpected += 1;
            return;
        };
        let ordinal = shape.ordinal(transaction, row);
        let expected = sink_postgres::event::to_json(
            &relation,
            Op::Insert,
            &Old::None,
            Some(&shape.tuple(ordinal)),
        )
        .expect("generated event")
        .to_string();
        let partition = message.partition() as u64;
        if message.payload().map(hash) != Some(hash(expected.as_bytes()))
            || partition != ordinal % partitions
            || header("xid") != Some(&(1000 + transaction).to_string())
        {
            out.differing += 1;
        }
        if std::mem::replace(&mut seen[ordinal as usize], true) {
            out.duplicates += 1;
            return;
        }
        out.distinct += 1;
        let newest = &mut newest[partition as usize];
        if newest.is_some_and(|newest| newest > ordinal) {
            out.disorder += 1;
        }
        *newest = Some(newest.map_or(ordinal, |n| n.max(ordinal)));
    })?;
    if !found {
        return Err(Error::fatal(format!(
            "topic {} does not exist",
            config.topic
        )));
    }
    // Within a partition every event before the newest one must be there.
    for newest in newest.iter().flatten() {
        let partition = newest % partitions;
        out.holes += (partition..*newest)
            .step_by(partitions as usize)
            .filter(|ordinal| !seen[*ordinal as usize])
            .count() as u64;
    }
    out.global_prefix = seen.iter().take(out.distinct as usize).all(|seen| *seen);
    let complete = shape.transactions_until(until) * shape.rows;
    out.missing = seen[..complete as usize].iter().filter(|s| !**s).count() as u64;
    Ok(out)
}

pub fn until_text(until: Lsn) -> String {
    lsn(until)
}
