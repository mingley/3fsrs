//! A target that returns while clients keep writing to its chain.

mod cluster;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use cluster::*;
use threefs_chunk::{ChunkEngine, EngineConfig};
use threefs_core::{ChunkId, Result, StatusCode, TargetId};
use threefs_net::Security;
use threefs_proto::protocol::{CURRENT, OLDEST};
use threefs_proto::services::{ChainEpoch, WriteChunk};
use threefs_storage::format_target;
use tokio::task::JoinSet;
use tokio::time::timeout;

/// Enough for several pages of the index.
const KEYS: usize = 700;
const WRITERS: usize = 8;

fn key(n: usize) -> String {
    format!("key-{n:05}")
}

fn value(n: usize, sequence: u64) -> String {
    format!("{n:05}-{sequence:08}")
}

/// Write `keys` in turn until told to stop. Returns the last number used.
async fn keep_writing(
    address: std::net::SocketAddr,
    at: ChainEpoch,
    keys: Vec<usize>,
    stop: Arc<AtomicBool>,
) -> Result<(Vec<usize>, u64)> {
    let pool = Pool::default();
    let mut sequence = 1;
    while !stop.load(Ordering::SeqCst) {
        sequence += 1;
        for &n in &keys {
            let request = WriteChunk {
                at: at.clone(),
                chunk: ChunkId::new(key(n)),
                tag: tag(1, sequence),
                flags: 0,
                offset: 0,
                data: value(n, sequence).into(),
            };
            // The head may not lead this version yet.
            while let Err(error) = pool.call(address, &request).await {
                assert!(!stop.load(Ordering::SeqCst), "{error}");
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
    }
    Ok((keys, sequence))
}

/// Kill node 3, and start it again once the others go on without it, as a build
/// of this protocol number. Returns before they feed it.
async fn rejoin(c: &mut Cluster, number: u8, empty: bool) -> Result<()> {
    c.kill(3);
    c.expire().await;
    c.settle().await;
    if empty {
        c.close(3).await;
        std::fs::remove_dir_all(c.path(3))?;
        format_target(&c.path(3), CLUSTER, TargetId(3), LAYOUT)?;
    }
    let mut config = config(&c.root, 3, false);
    config.security = Security::trusted_network().speaking(number);
    c.start_with(config).await?;
    while c.route().syncing().is_none() {
        c.servers[&3].heartbeat().await?;
        let _ = c.servers[&3].advance().await;
    }
    for server in c.servers.values() {
        server.heartbeat().await?;
    }
    Ok(())
}

async fn fill(c: &Cluster) -> Result<()> {
    let pool = Pool::default();
    for n in 0..KEYS {
        let request = WriteChunk {
            at: c.at(),
            chunk: ChunkId::new(key(n)),
            tag: tag(1, 1),
            flags: 0,
            offset: 0,
            data: value(n, 1).into(),
        };
        pool.call(c.servers[&1].addresses().0, &request).await?;
    }
    Ok(())
}

/// Every page of the index always has a key with a write in progress.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_target_catches_up_however_busy_its_keys_are() -> Result<()> {
    let mut c = Cluster::new("feed-busy", 3).await?;
    let head = c.servers[&1].addresses().0;
    fill(&c).await?;
    rejoin(&mut c, CURRENT, false).await?;
    let stop = Arc::new(AtomicBool::default());
    let mut writers = JoinSet::new();
    for writer in 0..WRITERS {
        // Those at the end of a page have the most time to change while it is
        // read.
        let keys = (writer..KEYS).step_by(WRITERS);
        let keys = keys.filter(|n| n % 256 >= 200).collect();
        writers.spawn(keep_writing(head, c.at(), keys, Arc::clone(&stop)));
    }
    // Until the members have adopted this version, nothing goes on.
    let mut attempts = 0;
    let fed = loop {
        for node in [1, 3] {
            let _ = c.servers[&node].advance().await;
        }
        attempts += 1;
        match c.servers[&2].advance().await {
            Ok(_) => break Ok(()),
            // Otherwise it waits for something else.
            Err(error) if error.code() == StatusCode::TransactionConflict => break Err(error),
            Err(error) if attempts == 1000 => break Err(error),
            Err(_) => {}
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    };
    stop.store(true, Ordering::SeqCst);
    let mut last = vec![1; KEYS];
    while let Some(writer) = writers.join_next().await {
        let (keys, sequence) = writer.unwrap()?;
        keys.iter().for_each(|&n| last[n] = sequence);
    }
    fed?;
    c.settle().await;
    assert_eq!(c.serving().len(), 3);
    for (n, sequence) in last.into_iter().enumerate() {
        c.check(&key(n), Some(&value(n, sequence))).await;
    }
    Ok(())
}

/// The connection to it may break or the other side may be slow at any time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_interrupted_feed_goes_on_where_it_stopped() -> Result<()> {
    let mut c = Cluster::new("feed-resume", 3).await?;
    fill(&c).await?;
    rejoin(&mut c, CURRENT, true).await?;
    let mut interrupted = 0;
    // Far less than it takes to copy everything.
    let limit = Duration::from_millis(40);
    while !matches!(timeout(limit, c.servers[&2].advance()).await, Ok(Ok(_))) {
        interrupted += 1;
        assert!(interrupted < 1000, "no progress");
        for node in [1, 3] {
            let _ = c.servers[&node].advance().await;
        }
    }
    c.settle().await;
    assert_eq!(c.serving().len(), 3);
    for n in 0..KEYS {
        c.check(&key(n), Some(&value(n, 1))).await;
    }
    Ok(())
}

/// A small change of a large value travels as a patch.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_target_that_catches_up_takes_small_changes_at_once() -> Result<()> {
    const SIZE: usize = 300_000;
    let layout = EngineConfig {
        max_chunk: 1 << 20,
        regions: 40,
    };
    for number in OLDEST..=CURRENT {
        let mut c = Cluster::with_layout(&format!("feed-patch-{number}"), 3, layout).await?;
        let head = c.servers[&1].addresses().0;
        let write = |at, sequence, offset: u32, data: Vec<u8>| WriteChunk {
            at,
            chunk: ChunkId::new("large"),
            tag: tag(1, sequence),
            flags: 0,
            offset,
            data: data.into(),
        };
        call(head, &write(c.at(), 1, 0, vec![1; SIZE])).await?;
        rejoin(&mut c, number, false).await?;
        while c.servers[&2].advance().await.is_err() {
            for node in [1, 3] {
                let _ = c.servers[&node].advance().await;
            }
        }
        let _ = c.servers[&1].advance().await;
        assert!(c.route().syncing().is_some(), "it has not reported yet");
        for sequence in 2..5 {
            let offset = sequence as u32 * 10_000;
            call(head, &write(c.at(), sequence, offset, vec![2; 1000])).await?;
        }
        c.settle().await;
        assert_eq!(c.serving(), [1, 2, 3]);
        for server in std::mem::take(&mut c.servers).into_values() {
            server.shutdown().await?;
        }
        let images = [1, 2, 3].map(|node| {
            let engine = ChunkEngine::open_with_config(&c.path(node), layout).unwrap();
            let chunk = engine.get(&ChunkId::new("large")).unwrap();
            (chunk.meta().version, chunk.read().unwrap())
        });
        assert!(images[0] == images[2] && images[1] == images[2]);
    }
    Ok(())
}
