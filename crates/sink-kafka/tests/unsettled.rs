//! Makes the state a broker was left in when it was killed during a commit while
//! `min.insync.replicas` was not met (seen in CI, notes/dev-log-v0.9.md): the coordinator
//! has accepted the commit, and the markers that make its records readable cannot be
//! written. The position record of that transaction is then in the topic and no consumer
//! of committed records sees it.
//!
//! The test writes a position record with the position `UNSETTLED_LSN` into the sink
//! `UNSETTLED_SINK` (`kafka://brokers/prefix`, set up before, slot `UNSETTLED_SLOT`) in a
//! transaction of its own. When the record is in the topic it creates the file `sent` in
//! `UNSETTLED_DIR` and waits for the file `raised`: whoever runs the test raises
//! `min.insync.replicas` of the position's topic above the replicas that are in sync in
//! between (`scripts/kafka-cluster.sh`, the part `unsettled`). Then it commits, and checks
//! that the commit is answered, that the position that can be read is the old one, and
//! that `sink_kafka::unsettled` says so. It leaves the sink in that state.
//!
//! Without `UNSETTLED_SINK` the test does nothing.
use rdkafka::{
    producer::{BaseProducer, BaseRecord, Producer},
    ClientConfig,
};
use sink_kafka::{stored, unsettled, Config, Position};
use std::{path::PathBuf, sync::Arc, time::Duration};

#[tokio::test(flavor = "multi_thread")]
async fn a_commit_the_brokers_cannot_finish_leaves_the_old_position_readable() {
    let Ok(sink) = std::env::var("UNSETTLED_SINK") else {
        return;
    };
    let var = |name: &str| std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set"));
    let slot = var("UNSETTLED_SLOT");
    let dir = PathBuf::from(var("UNSETTLED_DIR"));
    let position = cdc_core::parse_lsn(&var("UNSETTLED_LSN")).expect("UNSETTLED_LSN");
    cdc_core::set_names(&slot, "row_lab_pub").unwrap();
    let config = Arc::new(Config::parse(&sink).unwrap());

    let before = stored(config.clone())
        .await
        .unwrap()
        .expect("the sink is set up");
    assert!(
        before.lsn < position,
        "the sink is already at {position:#x}"
    );
    assert!(!unsettled(config.clone()).await.unwrap());

    let producer: BaseProducer = ClientConfig::new()
        .set("bootstrap.servers", &config.brokers)
        .set("transactional.id", "pg-row-cdc-unsettled-test")
        .set("linger.ms", "0")
        .create()
        .unwrap();
    let limit = Duration::from_secs(60);
    producer.init_transactions(limit).unwrap();
    producer.begin_transaction().unwrap();
    let record = Position {
        lsn: position,
        ..before.clone()
    }
    .to_bytes();
    let topic = config.checkpoint_topic();
    producer
        .send(
            BaseRecord::to(&topic)
                .partition(0)
                .key(slot.as_bytes())
                .payload(&record),
        )
        .map_err(|(e, _)| e)
        .unwrap();
    producer.flush(limit).unwrap();
    // An open transaction: records after the last one that can be read.
    assert!(unsettled(config.clone()).await.unwrap());

    std::fs::write(dir.join("sent"), "").unwrap();
    for _ in 0..600 {
        if dir.join("raised").exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(
        dir.join("raised").exists(),
        "nobody raised min.insync.replicas"
    );

    // The coordinator records the commit in its own topic and answers; the markers are for
    // the partition that now refuses them.
    producer.commit_transaction(limit).unwrap();
    println!("commit answered");
    tokio::time::sleep(Duration::from_secs(3)).await;
    let readable = stored(config.clone()).await.unwrap().unwrap();
    assert_eq!(
        readable.lsn, before.lsn,
        "the committed position can be read: the markers were written"
    );
    assert!(unsettled(config.clone()).await.unwrap());
    println!(
        "unsettled readable={:#x} committed={position:#x}",
        readable.lsn
    );
}
