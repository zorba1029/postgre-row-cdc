//! Settings of one run, read from the environment so that the script can vary one at a time.
use crate::generator::Shape;
use std::{env, str::FromStr, time::Duration};

fn var<T: FromStr>(name: &str) -> Option<T> {
    let text = env::var(name).ok()?;
    match text.parse() {
        Ok(value) => Some(value),
        Err(_) => panic!("{name}={text} cannot be read"),
    }
}

#[derive(Debug, Clone)]
pub struct Config {
    pub brokers: String,
    /// The topic of the events. The position is kept in `<topic>.checkpoint`.
    pub topic: String,
    pub partitions: i32,
    pub transaction_timeout_ms: u64,
    /// Upper limit of what the client keeps in memory before the broker confirmed it.
    pub queue_kbytes: Option<u64>,
    pub message_max_bytes: Option<u64>,
    /// Further settings of the producing client, `name=value,name=value`.
    pub client_settings: Vec<(String, String)>,
    /// File that gets one line per commit the sink confirmed.
    pub ack_log: Option<String>,
    pub faults: Faults,
}

/// Deliberate misbehaviour, to see what the topic looks like afterwards.
#[derive(Debug, Clone, Default)]
pub struct Faults {
    /// The process ends, without any cleaning up, when this many events were written.
    pub crash_after_writes: Option<u64>,
    /// Wait this long between reading the sink's state and opening the sink.
    pub pause_before_open: Duration,
    /// Do not compare the position again after the sink was opened.
    pub no_recheck: bool,
    /// Commits (counted from 1 over the whole process) that are given up right after they
    /// were started, as a time limit in the pipeline would do. The call itself goes on.
    pub abandon_commits: Vec<u64>,
    /// The first commit waits this long after its events were sent.
    pub stall_first_commit: Duration,
    /// Call the client's commit while results of messages are still outstanding.
    pub no_delivery_wait: bool,
}

impl Config {
    pub fn from_env() -> Self {
        let millis = |name| Duration::from_millis(var(name).unwrap_or(0));
        Self {
            brokers: var("KC_BROKERS").unwrap_or_else(|| "127.0.0.1:55492".into()),
            topic: var("KC_TOPIC").unwrap_or_else(|| "kc.events".into()),
            partitions: var("KC_PARTITIONS").unwrap_or(1),
            transaction_timeout_ms: var("KC_TXN_TIMEOUT_MS").unwrap_or(60_000),
            queue_kbytes: var("KC_QUEUE_KBYTES"),
            message_max_bytes: var("KC_MESSAGE_MAX_BYTES"),
            client_settings: var::<String>("KC_CLIENT")
                .unwrap_or_default()
                .split(',')
                .filter(|setting| !setting.is_empty())
                .map(|setting| {
                    let (name, value) = setting.split_once('=').expect("KC_CLIENT");
                    (name.to_string(), value.to_string())
                })
                .collect(),
            ack_log: var("KC_ACK_LOG"),
            faults: Faults {
                crash_after_writes: var("KC_CRASH_AFTER_WRITES"),
                pause_before_open: millis("KC_PAUSE_BEFORE_OPEN_MS"),
                no_recheck: var::<u8>("KC_NO_RECHECK") == Some(1),
                abandon_commits: var::<String>("KC_ABANDON_COMMITS")
                    .map(|list| {
                        list.split(',')
                            .map(|n| n.parse().expect("KC_ABANDON_COMMITS"))
                            .collect()
                    })
                    .unwrap_or_default(),
                stall_first_commit: millis("KC_STALL_FIRST_COMMIT_MS"),
                no_delivery_wait: var::<u8>("KC_NO_DELIVERY_WAIT") == Some(1),
            },
        }
    }

    pub fn checkpoint_topic(&self) -> String {
        format!("{}.checkpoint", self.topic)
    }

    /// One writer per topic: the broker lets only the newest producer with this id commit.
    pub fn transactional_id(&self) -> String {
        format!("kc.{}", self.topic)
    }
}

pub fn shape_from_env() -> Shape {
    Shape {
        transactions: var("KC_TRANSACTIONS").unwrap_or(100),
        rows: var("KC_ROWS").unwrap_or(10),
        payload: var("KC_PAYLOAD").unwrap_or(100),
        pace: Duration::from_millis(var("KC_PACE_MS").unwrap_or(0)),
    }
}
