//! Reads the tables of the publication under a snapshot and throws the rows away: what the
//! readers of a snapshot can do when nothing stores the rows (scripts/snapshot-bench.sh).
//!
//!   snapshot_read URL WORKERS CHUNK_BLOCKS
//!
//! Prints `rows seconds` on stdout. Creates a temporary slot, nothing else.
use anyhow::{Context, Result};
use cdc_core::{Piece, Progress, Snapshot, TableProgress};
use source_postgres::PgSnapshot;
use std::time::Instant;

fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let url = args
        .next()
        .context("usage: snapshot_read URL WORKERS CHUNK_BLOCKS")?;
    let workers: u32 = args.next().context("WORKERS")?.parse()?;
    let blocks: u32 = args.next().context("CHUNK_BLOCKS")?.parse()?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let mut snapshot = PgSnapshot::new(&url, blocks, workers);
        let tables = snapshot.tables().await?;
        let wanted = tables.into_iter().map(|table| TableProgress {
            table,
            progress: Progress::Pending,
        });
        snapshot.start(wanted.collect()).await?;
        let begun = Instant::now();
        let mut rows = 0u64;
        while let Some(piece) = snapshot.next().await? {
            if let Piece::Chunk { rows: chunk, .. } = piece {
                rows += chunk.len() as u64;
            }
        }
        println!("{rows} {:.3}", begun.elapsed().as_secs_f64());
        snapshot.close().await?;
        Ok(())
    })
}
