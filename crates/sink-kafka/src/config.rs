//! Where the Kafka sink writes, and the settings of its client.
use anyhow::{ensure, Context, Result};
use cdc_core::Keys;
use std::time::Duration;

/// What the address of a Kafka sink begins with.
pub const SCHEME: &str = "kafka://";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    /// `host:port[,host:port...]`.
    pub brokers: String,
    /// Every topic of this sink is `<prefix>.…`. One prefix is one sink.
    pub prefix: String,
    /// Partitions and replicas of a table's topic that this sink creates. A topic that
    /// exists is used as it is.
    pub partitions: i32,
    pub replication: i32,
    /// The longest one transaction of the source may take to send. The broker aborts a
    /// transaction that is open for longer, and refuses a value above its own limit
    /// (`transaction.max.timeout.ms`, 15 minutes unless changed).
    pub transaction_timeout_ms: u64,
    /// Upper limit of what the client holds before the broker has confirmed it. When it is
    /// reached `write` waits, and the pipeline stops reading the source.
    pub queue_kbytes: u64,
    /// Further settings of the producing client. Those that say how a broker is reached
    /// ([`Config::connection`]) are given to every client of the sink.
    pub client: Vec<(String, String)>,
    /// What keys the records of tables whose identity names no columns. The encoder does it;
    /// the sink remembers it, because a table that is keyed differently from one day to the
    /// next has a row's changes in two partitions.
    pub keys: Keys,
    /// The form of the events, for the position record: what the encoder makes.
    pub format: String,
    /// One call of the client while the sink is opened. The pipeline gives the whole
    /// opening its own limit (10 s unless changed), and the client waits for as long as it
    /// is told when the broker cannot be reached: this must be shorter.
    pub open_step: Duration,
    /// Committing and aborting a transaction. Shorter than the pipeline's limit of one call
    /// of the sink (30 s unless changed), so that a commit that failed for taking too long
    /// can still find out who holds the sink.
    pub commit_limit: Duration,
    pub abort_limit: Duration,
}

impl Config {
    /// `kafka://<broker>[,<broker>...]/<prefix>`, everything else at its default.
    pub fn parse(url: &str) -> Result<Self> {
        let form = "a Kafka sink is kafka://<host:port>[,<host:port>...]/<prefix>";
        let rest = url.strip_prefix(SCHEME).context(form)?;
        let (brokers, prefix) = rest.split_once('/').context(form)?;
        ensure!(
            !brokers.is_empty() && brokers.split(',').all(|broker| !broker.trim().is_empty()),
            "{form}"
        );
        // No dot: `<prefix>.checkpoint` and `<prefix>.<schema>.<table>` can then never be
        // taken for a topic of another prefix.
        ensure!(
            !prefix.is_empty()
                && prefix.len() <= 64
                && prefix
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-'),
            "the prefix of a Kafka sink is 1 to 64 of the characters a-z A-Z 0-9 _ -; got {prefix:?}"
        );
        Ok(Self {
            brokers: brokers.to_owned(),
            prefix: prefix.to_owned(),
            partitions: 1,
            replication: 1,
            transaction_timeout_ms: 900_000,
            queue_kbytes: 32 * 1024,
            client: vec![],
            keys: Keys::default(),
            format: crate::position::NATIVE.to_owned(),
            open_step: Duration::from_secs(6),
            commit_limit: Duration::from_secs(20),
            abort_limit: Duration::from_secs(10),
        })
    }

    /// The settings of `client` that every client needs to reach the brokers at all:
    /// encryption, authentication and the socket. The others belong to the producer.
    pub fn connection(&self) -> impl Iterator<Item = &(String, String)> {
        const PREFIXES: [&str; 6] = [
            "security.",
            "ssl.",
            "sasl.",
            "enable.ssl.",
            "socket.",
            "broker.address.",
        ];
        self.client
            .iter()
            .filter(|(name, _)| PREFIXES.iter().any(|prefix| name.starts_with(prefix)))
    }

    /// The position, the source this sink belongs to, and who holds it.
    pub fn checkpoint_topic(&self) -> String {
        format!("{}.checkpoint", self.prefix)
    }

    /// The versions of the tables' schemas.
    pub fn schemas_topic(&self) -> String {
        format!("{}.schemas", self.prefix)
    }

    /// How far the snapshot of each table is.
    pub fn snapshots_topic(&self) -> String {
        format!("{}.snapshots", self.prefix)
    }

    /// One writer per sink: the broker lets only the newest producer with this id commit.
    pub fn transactional_id(&self) -> String {
        format!("pg-row-cdc.{}", self.prefix)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_address_names_brokers_and_a_prefix() {
        let config = Config::parse("kafka://127.0.0.1:9092,other:9093/lab").unwrap();
        assert_eq!(config.brokers, "127.0.0.1:9092,other:9093");
        assert_eq!(config.prefix, "lab");
        assert_eq!(config.checkpoint_topic(), "lab.checkpoint");
        assert_eq!(config.schemas_topic(), "lab.schemas");
        assert_eq!(config.transactional_id(), "pg-row-cdc.lab");
        assert_eq!((config.partitions, config.replication), (1, 1));
        // The broker's own upper limit.
        assert_eq!(config.transaction_timeout_ms, 900_000);
    }

    #[test]
    fn an_address_that_names_no_sink_is_refused() {
        for url in [
            "postgresql://127.0.0.1/db",
            "kafka://127.0.0.1:9092",
            "kafka://127.0.0.1:9092/",
            "kafka:///lab",
            "kafka://a:1,,b:2/lab",
            "kafka://127.0.0.1:9092/a.b",
            "kafka://127.0.0.1:9092/a/b",
            "kafka://127.0.0.1:9092/a b",
        ] {
            assert!(Config::parse(url).is_err(), "{url}");
        }
    }
}
