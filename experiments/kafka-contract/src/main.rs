//! The Kafka contract experiment (notes/v0.4-spec.md 3.9): the pipeline of `cdc-engine` with a
//! Kafka sink, and a checker that reads the topic back. `run.sh` drives it; the findings are
//! in notes/kafka-contract-report.md.
//!
//! ```text
//! kafka-contract setup [--no-init]   topics, and the record that makes the sink initialised
//! kafka-contract run [--once]        the pipeline: generator source -> Kafka sink
//! kafka-contract inspect             the state of the sink
//! kafka-contract check [--complete] [--acked LSN]
//! kafka-contract bench               time of a commit, without the pipeline
//! kafka-contract discard             writes one transaction and discards it
//! ```
mod check;
mod config;
mod connector;
mod generator;
mod sink;

use anyhow::{anyhow, bail, Context, Result};
use cdc_core::{lsn, parse_lsn, Sink, SinkState};
use cdc_engine::supervisor;
use config::Config;
use connector::KafkaConnector;
use generator::{Shape, ORIGIN};
use rdkafka::{
    admin::{AdminClient, AdminOptions, NewTopic, TopicReplication},
    client::DefaultClientContext,
    error::RDKafkaErrorCode,
    ClientConfig,
};
use sink::{KafkaSink, Stats};
use std::{
    env,
    future::pending,
    sync::{atomic::Ordering, Arc},
    time::{Duration, Instant},
};
use tokio::task::spawn_blocking;
use tracing::{error, info};

#[tokio::main]
async fn main() {
    cdc_telemetry::init();
    let code = match command().await {
        Ok(code) => code,
        Err(e) => {
            error!("{e:#}");
            1
        }
    };
    std::process::exit(code);
}

async fn command() -> Result<i32> {
    let args: Vec<String> = env::args().skip(1).collect();
    let flag = |name: &str| args.iter().any(|a| a == name);
    let config = Arc::new(Config::from_env());
    let shape = config::shape_from_env();
    match args.first().map(String::as_str) {
        Some("setup") => setup(config, !flag("--no-init")).await,
        Some("run") => run(config, shape, flag("--once")).await,
        Some("inspect") => inspect(config).await,
        Some("check") => {
            let acked = match args.iter().position(|a| a == "--acked") {
                Some(at) => Some(
                    args.get(at + 1)
                        .and_then(|text| parse_lsn(text))
                        .context("--acked LSN")?,
                ),
                None => None,
            };
            check(config, shape, flag("--complete"), acked).await
        }
        Some("bench") => bench(config, shape).await,
        Some("discard") => discard(config, shape).await,
        _ => bail!(
            "setup | run [--once] | inspect | check [--complete] [--acked LSN] | bench | discard"
        ),
    }
}

/// Creates the event topic and the checkpoint topic. A topic that exists is left as it is.
async fn setup(config: Arc<Config>, initialise: bool) -> Result<i32> {
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", &config.brokers)
        .create()?;
    let checkpoint = config.checkpoint_topic();
    let mut events = NewTopic::new(&config.topic, config.partitions, TopicReplication::Fixed(1));
    let settings = env::var("KC_TOPIC_CONFIG").unwrap_or_default();
    for setting in settings.split(',').filter(|s| !s.is_empty()) {
        let (name, value) = setting.split_once('=').context("KC_TOPIC_CONFIG")?;
        events = events.set(name, value);
    }
    // One partition: the position records must have one order. Compacted: only the last
    // record of the key is needed.
    let positions =
        NewTopic::new(&checkpoint, 1, TopicReplication::Fixed(1)).set("cleanup.policy", "compact");
    let options = AdminOptions::new().request_timeout(Some(Duration::from_secs(20)));
    for result in admin.create_topics([&events, &positions], &options).await? {
        match result {
            Ok(_) | Err((_, RDKafkaErrorCode::TopicAlreadyExists)) => {}
            Err((topic, code)) => bail!("topic {topic}: {code}"),
        }
    }
    // A new topic takes a moment until its partitions have a leader; reading it before
    // that fails in a way that passes.
    let mut tries = 0;
    loop {
        let done = if initialise {
            sink::initialise(config.clone()).await
        } else {
            sink::stored(config.clone()).await.map(|_| ())
        };
        match done {
            Err(e) if e.is_transient() && tries < 40 => {
                tries += 1;
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            done => break done?,
        }
    }
    Ok(0)
}

fn percentile(sorted: &[u64], percent: usize) -> f64 {
    match sorted.len() {
        0 => 0.0,
        n => sorted[((n - 1) * percent) / 100] as f64 / 1000.0,
    }
}

/// Runs the pipeline. Without `--once` it restarts after transient errors and ends when the
/// generator's last transaction is committed, or on Ctrl+C.
async fn run(config: Arc<Config>, shape: Shape, once: bool) -> Result<i32> {
    let stats = Arc::new(Stats::default());
    let mut connector = KafkaConnector {
        config,
        shape,
        stats: stats.clone(),
        held: None,
    };
    let end = shape.wal_end();
    let done = stats.clone();
    let stop = async move {
        let reached = async {
            if once {
                pending::<()>().await;
            }
            while done.committed.load(Ordering::Relaxed) < end {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::select! {
            _ = reached => {}
            _ = tokio::signal::ctrl_c() => {}
        }
    };
    let started = Instant::now();
    let result = supervisor::run(&mut connector, cdc_engine::Settings::default(), once, 1, stop).await;
    let elapsed = started.elapsed();
    let mut commits = stats.commit_micros.lock().unwrap().clone();
    commits.sort_unstable();
    let events = stats.events.load(Ordering::Relaxed);
    // From the first event written to the last commit: without connecting and opening.
    let storing = stats
        .span
        .lock()
        .unwrap()
        .map_or(Duration::ZERO, |(first, last)| last - first);
    println!(
        "result ok={} events={events} commits={} elapsed_ms={} storing_ms={} events_per_s={:.0} \
         commit_ms_p50={:.2} commit_ms_p95={:.2} commit_ms_max={:.2} queue_full={} committed={}",
        result.is_ok(),
        commits.len(),
        elapsed.as_millis(),
        storing.as_millis(),
        events as f64 / storing.as_secs_f64().max(0.001),
        percentile(&commits, 50),
        percentile(&commits, 95),
        percentile(&commits, 100),
        stats.queue_full.load(Ordering::Relaxed),
        lsn(stats.committed.load(Ordering::Relaxed)),
    );
    result.map(|()| 0)
}

async fn inspect(config: Arc<Config>) -> Result<i32> {
    let found = sink::stored(config).await?;
    match found.state {
        SinkState::Uninitialised => println!("sink state=uninitialised"),
        SinkState::Initialised {
            source,
            timeline,
            checkpoint,
            ..
        } => println!(
            "sink state=initialised source={source} timeline={timeline} checkpoint={} generation={} records={}",
            lsn(checkpoint),
            found.holder.map_or(0, |holder| holder.generation),
            found.records
        ),
    }
    Ok(0)
}

/// Compares the topic with the generator. Always required: nothing at or before the
/// checkpoint is missing among the committed messages (S3), and no message differs from what
/// its key stands for (S4). `--complete`: every event is there, and the committed messages
/// hold each exactly once. `--acked`: the checkpoint is at least that position (S1).
async fn check(
    config: Arc<Config>,
    shape: Shape,
    complete: bool,
    acked: Option<u64>,
) -> Result<i32> {
    let checkpoint = match sink::stored(config.clone()).await?.state {
        SinkState::Initialised { checkpoint, .. } => checkpoint,
        SinkState::Uninitialised => bail!("the sink is not initialised"),
    };
    let until = acked.map_or(checkpoint, |acked| acked.max(checkpoint));
    let (committed, uncommitted) = spawn_blocking(move || {
        Ok::<_, cdc_core::Error>((
            check::view(&config, &shape, true, until)?,
            check::view(&config, &shape, false, 0)?,
        ))
    })
    .await??;
    println!("{}", committed.line("committed"));
    println!("{}", uncommitted.line("uncommitted"));
    let mut wrong = vec![];
    let mut require = |holds: bool, what: &str| {
        if !holds {
            wrong.push(what.to_string());
        }
    };
    require(
        committed.missing == 0,
        "events at or before the checkpoint are missing",
    );
    require(
        committed.unexpected + committed.differing + uncommitted.unexpected + uncommitted.differing
            == 0,
        "a message is not what its key stands for",
    );
    require(
        committed.disorder + committed.holes == 0,
        "committed messages out of order or with holes",
    );
    if let Some(acked) = acked {
        require(
            checkpoint >= acked,
            "the checkpoint is behind a confirmed commit",
        );
    }
    if complete {
        require(
            checkpoint == shape.wal_end(),
            "the checkpoint is not at the end",
        );
        require(
            committed.exact(&shape),
            "the committed messages are not exactly the events",
        );
        require(
            uncommitted.sound(&shape),
            "the uncommitted view lacks events",
        );
    }
    println!(
        "check checkpoint={} until={} verdict={}{}",
        lsn(checkpoint),
        check::until_text(until),
        if wrong.is_empty() { "ok" } else { "bad" },
        wrong.iter().map(|w| format!(" [{w}]")).collect::<String>()
    );
    Ok(i32::from(!wrong.is_empty()))
}

/// Time of `commit` for three sizes of batch, measured on the sink alone.
async fn bench(config: Arc<Config>, shape: Shape) -> Result<i32> {
    sink::initialise(config.clone()).await?;
    let stats = Arc::new(Stats::default());
    let (mut sink, start) = KafkaSink::open(config, stats.clone(), None).await?;
    let start = start.ok_or_else(|| anyhow!("not initialised"))?;
    let mut transaction = (start - ORIGIN) / 0x1000;
    let wide = Shape {
        rows: 1000,
        ..shape
    };
    let commits: u64 =
        env::var("KC_BENCH_COMMITS").map_or(300, |n| n.parse().expect("KC_BENCH_COMMITS"));
    for (name, rows, commits) in [
        ("position-only", 0, commits),
        ("1-event", 1, commits),
        ("1000-events", 1000, commits / 3),
    ] {
        stats.commit_micros.lock().unwrap().clear();
        let started = Instant::now();
        for _ in 0..commits {
            for row in 0..rows {
                sink.write(sink::event(&wide, transaction, row)).await?;
            }
            transaction += 1;
            sink.commit(ORIGIN + transaction * 0x1000).await?;
        }
        let elapsed = started.elapsed();
        let mut times = stats.commit_micros.lock().unwrap().clone();
        times.sort_unstable();
        println!(
            "bench case={name} commits={commits} commit_ms_mean={:.2} commit_ms_p50={:.2} \
             commit_ms_p95={:.2} commit_ms_max={:.2} commits_per_s={:.0} events_per_s={:.0}",
            times.iter().sum::<u64>() as f64 / 1000.0 / times.len() as f64,
            percentile(&times, 50),
            percentile(&times, 95),
            percentile(&times, 100),
            commits as f64 / elapsed.as_secs_f64(),
            (commits * rows) as f64 / elapsed.as_secs_f64(),
        );
    }
    sink.close().await?;
    Ok(0)
}

/// Writes the first transaction of the generator and discards it.
async fn discard(config: Arc<Config>, shape: Shape) -> Result<i32> {
    let (mut sink, _) = KafkaSink::open(config, Arc::default(), None).await?;
    for row in 0..shape.rows {
        sink.write(sink::event(&shape, 0, row)).await?;
    }
    // Everything that was written has left the client before the transaction is aborted.
    tokio::time::sleep(Duration::from_secs(1)).await;
    sink.discard().await?;
    info!(events = shape.rows, "written and discarded");
    sink.close().await?;
    Ok(0)
}
