//! Supervisor: starts the Receiver and the Sink and waits for them.
//!
//! Strategy is one-for-all: the two actors share the changes in flight in the channel, so when
//! one stops the other is stopped too. Restart with backoff is not implemented yet (stage 4);
//! an error ends the process and the next start resumes from the Sink's checkpoint.
use crate::{database_url, receiver, sink, sink::Durable, streaming, CrashAt};
use anyhow::{anyhow, Result};
use pgwire_replication::Lsn;
use postgres::Client;
use tokio::{
    sync::{mpsc, watch},
    task::JoinError,
};

/// Bounds the memory held between the two actors and is where backpressure starts.
const MAILBOX: usize = 1024;

fn outcome(name: &str, joined: Result<Result<()>, JoinError>) -> Result<()> {
    match joined {
        Ok(result) => result.map_err(|e| e.context(format!("{name} stopped"))),
        Err(e) => Err(anyhow!("{name} task: {e}")),
    }
}

/// `db` is the SQL connection that holds the advisory lock; it is only used before the actors start.
pub fn run(db: &mut Client, once: bool, crash_at: Option<CrashAt>) -> Result<()> {
    let start = streaming::durable_lsn(db)?;
    let until = if once {
        let now: String = db
            .query_one("SELECT pg_current_wal_lsn()::text", &[])?
            .get(0);
        Some(Lsn::parse(&now).map_err(|e| anyhow!("wal lsn: {e:?}"))?)
    } else {
        None
    };
    let config = streaming::replication_config(&database_url(), start)?;
    println!("consumer ready: public.orders (streaming from {start})");

    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async {
            let (changes_tx, changes_rx) = mpsc::channel(MAILBOX);
            let (durable_tx, durable_rx) = watch::channel(Durable {
                lsn: start.as_u64(),
                with_events: false,
            });
            let mut sink =
                tokio::spawn(sink::run(database_url(), changes_rx, durable_tx, crash_at));
            let mut receiver = tokio::spawn(receiver::run(
                config, changes_tx, durable_rx, until, crash_at,
            ));

            // A clean stop of one actor is followed by a clean stop of the other; an error
            // of one stops the other at once.
            tokio::select! {
                joined = &mut receiver => match outcome("receiver", joined) {
                    Ok(()) => outcome("sink", sink.await),
                    Err(e) => {
                        sink.abort();
                        Err(e)
                    }
                },
                joined = &mut sink => match outcome("sink", joined) {
                    Ok(()) => outcome("receiver", receiver.await),
                    Err(e) => {
                        receiver.abort();
                        Err(e)
                    }
                },
            }
        })
}
