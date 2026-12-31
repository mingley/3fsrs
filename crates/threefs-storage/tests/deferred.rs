//! Head and middle acknowledge a write before their own commit is durable.
//! Take that commit away again, on either or both, and nothing that was
//! acknowledged may be missing. `Cluster::kill` does so in every other test.

mod cluster;

use std::fs;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use std::time::Duration;

use cluster::*;
use threefs_chunk::{ChunkEngine, EngineConfig};
use threefs_core::{
    ChainVersion, ChannelId, ChannelSeqNum, ChunkId, ChunkVer, ClientId, FeatureFlags, NodeId,
    Result,
};
use threefs_storage::{LocalChain, Mutation, RequestId};

struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

async fn put(chain: &LocalChain, key: &str, sequence: u32, value: &'static str) -> Result<()> {
    let request = RequestId {
        client: ClientId(1),
        channel: ChannelId(1),
        sequence: ChannelSeqNum(sequence.into()),
    };
    let op = Mutation::Put(value.into());
    let id = ChunkId::new(key);
    let chain = chain.chain();
    let version = chain.update(&id, request, op, FeatureFlags::DEFAULT);
    assert_eq!(version.await?, ChunkVer(sequence));
    Ok(())
}

fn dirs(root: &Path) -> [PathBuf; 3] {
    [1, 2, 3].map(|node: u32| root.join(node.to_string()))
}

/// Committed and pending version.
fn state(dir: &Path, key: &str) -> (Option<u32>, Option<u32>) {
    let config = EngineConfig {
        max_chunk: 1 << 20,
        regions: 256,
    };
    let engine = ChunkEngine::open_with_config(dir, config).unwrap();
    let id = ChunkId::new(key);
    let version = |chunk: std::sync::Arc<threefs_chunk::Chunk>| chunk.meta().version.get();
    (
        engine.get(&id).ok().map(version),
        engine.pending(&id).map(version),
    )
}

#[tokio::test]
async fn a_local_chain_recovers_acknowledged_writes_from_any_mix_of_lost_commits() -> Result<()> {
    for lost in 0..4 {
        for repair in [false, true] {
            let root = scratch(&format!("deferred{lost}{repair}"));
            let _scratch = Scratch(root.clone());
            let dirs = dirs(&root);
            let chain = LocalChain::open(&root).await?;
            put(&chain, "k", 1, "one").await?;
            put(&chain, "k", 2, "two").await?;
            drop(chain);
            for (n, dir) in dirs.iter().enumerate() {
                let missing = lost & (1 << n) != 0;
                if missing {
                    assert_eq!(lose_commits(dir, 0), 1);
                }
                let expected = if missing {
                    (Some(1), Some(2))
                } else {
                    (Some(2), None)
                };
                assert_eq!(state(dir, "k"), expected);
            }
            if repair {
                // Losing a disk as well must not leave the chain stuck.
                fs::remove_dir_all(&dirs[1])?;
                assert_eq!(LocalChain::resync(&root, NodeId(2)).await?, 1);
            }
            let chain = LocalChain::open(&root).await?;
            for node in 1..=3 {
                let value = chain.chain().read(NodeId(node), &ChunkId::new("k")).await?;
                assert_eq!(value.as_deref(), Some(&b"two"[..]));
            }
            assert_eq!(chain.chain().verify().await?, 1);
            put(&chain, "k", 2, "two").await?;
            put(&chain, "k", 3, "six").await?;
        }
    }
    Ok(())
}

/// The head staged the next version, which wrote its earlier commit. The
/// middle never heard of the next version and lost that commit.
#[tokio::test]
async fn a_middle_may_be_one_commit_behind_the_head_and_its_intent() -> Result<()> {
    let root = scratch("deferred-behind");
    let _scratch = Scratch(root.clone());
    let [head, middle, _] = dirs(&root);
    let chain = LocalChain::open(&root).await?;
    put(&chain, "k", 1, "one").await?;
    drop(chain);
    let before = fs::read(middle.join("metadata.wal"))?;
    let chain = LocalChain::open(&root).await?;
    put(&chain, "k", 2, "two").await?;
    drop(chain);
    // Give the middle and the tail back their logs from before version two.
    // Neither store has reused a slot, because each replaced only one version.
    let tail = root.join("3");
    let log = fs::read(tail.join("metadata.wal"))?;
    fs::write(tail.join("metadata.wal"), &log[..before_last_put(&log)])?;
    fs::write(middle.join("metadata.wal"), &before)?;
    assert_eq!(lose_commits(&middle, 0), 1);
    assert_eq!(lose_commits(&head, 0), 1);
    assert_eq!(state(&head, "k"), (Some(1), Some(2)));
    assert_eq!(state(&middle, "k"), (None, Some(1)));
    assert_eq!(state(&tail, "k"), (Some(1), None));

    let chain = LocalChain::open(&root).await?;
    for node in 1..=3 {
        let value = chain.chain().read(NodeId(node), &ChunkId::new("k")).await?;
        assert_eq!(value.as_deref(), Some(&b"two"[..]));
    }
    assert_eq!(chain.chain().verify().await?, 1);
    Ok(())
}

/// The tail's log holds one record per write, all of the same size.
fn before_last_put(log: &[u8]) -> usize {
    let used = log.iter().rposition(|&b| b != 0).unwrap() + 1;
    20 + (used - 20) / 2
}

/// A former head must not become the tail with anything left to commit.
#[tokio::test]
async fn rotation_leaves_nothing_deferred() -> Result<()> {
    let root = scratch("deferred-rotation");
    let _scratch = Scratch(root.clone());
    let mut chain = LocalChain::open(&root).await?;
    put(&chain, "k", 1, "one").await?;
    chain.rotate(ChainVersion(1)).await?;
    let logs = dirs(&root).map(|dir| dir.join("metadata.wal"));
    let crashed = logs.each_ref().map(|log| fs::read(log).unwrap());
    drop(chain);
    for (log, bytes) in logs.iter().zip(crashed) {
        fs::write(log, bytes)?;
    }
    for dir in dirs(&root) {
        assert_eq!(state(&dir, "k"), (Some(1), None));
    }
    LocalChain::open(&root).await?;
    Ok(())
}

/// A replica that lost its lease and caught up again in the same process
/// drops what it finds pending after a crash. So its record of being complete
/// must not cover a commit that is only in memory.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn catching_up_makes_earlier_commits_durable() -> Result<()> {
    let mut c = Cluster::new("deferred-sync", 3).await?;
    c.write(1, "k", 1, "one").await?;
    c.manager.isolate(2, true);
    c.expire().await;
    // The others go on without it, and write nothing.
    for _ in 0..5 {
        let _ = c.round().await;
    }
    assert_eq!(c.serving().len(), 2);
    c.manager.isolate(2, false);
    c.settle().await;
    assert_eq!(c.serving().len(), 3);
    let log = c.path(2).join("metadata.wal");
    let crashed = fs::read(&log)?;
    c.kill(2);
    c.start(2).await?;
    c.servers.remove(&2).unwrap().shutdown().await?;
    fs::write(&log, crashed)?;
    let engine = ChunkEngine::open_with_config(&c.path(2), LAYOUT)?;
    assert!(engine.handle_uncommitted_chunks(&[]).is_empty());
    assert!(engine.get(&ChunkId::new("k")).is_ok());
    Ok(())
}

/// Any subset of servers crashes at once and restarts within its lease.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn servers_recover_acknowledged_writes_from_any_mix_of_lost_commits() -> Result<()> {
    for crash in 1..8_u32 {
        let mut c = Cluster::new(&format!("deferred-crash{crash}"), 3).await?;
        c.write(1, "k", 1, "one").await?;
        c.write(1, "k", 2, "two").await?;
        let dead: Vec<_> = (1..=3).filter(|n| crash & (1 << (n - 1)) != 0).collect();
        for &node in &dead {
            c.kill(node);
        }
        for &node in &dead {
            c.start(node).await?;
        }
        c.settle().await;
        assert_eq!(c.serving().len(), 3);
        c.check("k", Some("two")).await;
        assert_eq!(c.write(1, "k", 2, "two").await?, 2);
        assert_eq!(c.write(1, "k", 3, "six").await?, 3);
        c.check("k", Some("six")).await;
    }
    Ok(())
}

/// The tail keeps an image whose copies in front of it have rotted.
#[tokio::test]
async fn a_local_chain_takes_damaged_writes_from_the_tail() -> Result<()> {
    let root = scratch("deferred-damaged");
    let _scratch = Scratch(root.clone());
    let chain = LocalChain::open(&root).await?;
    put(&chain, "k", 1, "one").await?;
    drop(chain);
    for dir in &dirs(&root)[..2] {
        assert_eq!(lose_commits(dir, 0), 1);
        // The only chunk is in the first slot.
        let file = fs::File::options()
            .write(true)
            .open(dir.join("extents.bin"))?;
        file.write_all_at(b"rot", 0)?;
    }
    let chain = LocalChain::open(&root).await?;
    for node in 1..=3 {
        let value = chain.chain().read(NodeId(node), &ChunkId::new("k")).await?;
        assert_eq!(value.as_deref(), Some(&b"one"[..]));
    }
    assert_eq!(chain.chain().verify().await?, 1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_idle_disk_writes_its_commits() -> Result<()> {
    let c = Cluster::new("deferred-idle", 3).await?;
    c.write(1, "k", 1, "one").await?;
    let logs = [1, 2, 3].map(|node| c.path(node).join("metadata.wal"));
    let read = || logs.each_ref().map(|log| fs::read(log).unwrap());
    let before = read();
    let changed = || {
        let now = read();
        [0, 1, 2].map(|n| before[n] != now[n])
    };
    // The first look only notes how long the log is.
    for server in c.servers.values() {
        server.check_disks().await?;
    }
    assert_eq!(changed(), [false; 3]);
    for _ in 0..1000 {
        for server in c.servers.values() {
            server.check_disks().await?;
        }
        if changed() == [true, true, false] {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("still {:?}", changed());
}

/// Replica 2 is the last one that serves and feeds replica 3, but still has a
/// write from the previous chain version that the head must finish. Until then
/// it takes new writes without answering for keys in progress. Its commits may
/// be deferred, although they make these writes visible.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_feeding_replica_keeps_writes_from_before_it_settled() -> Result<()> {
    let mut c = Cluster::new("deferred-feeding", 3).await?;
    c.write(1, "k", 1, "one").await?;
    c.kill(3);
    // Leaves an intent at both, for the next chain versions to finish.
    assert!(c.write(1, "k", 2, "two").await.is_err());
    c.expire().await;
    c.start(3).await?;
    // Let replica 3 rejoin while the others only hear about it.
    while c.route().syncing().is_none() {
        for server in c.servers.values() {
            let _ = server.heartbeat().await;
        }
        let _ = c.servers[&3].advance().await;
    }
    for server in c.servers.values() {
        server.heartbeat().await?;
    }
    // Nobody can join before the others know the version.
    let _ = c.servers[&1].advance().await;
    let waits = c.servers[&2].advance().await.unwrap_err();
    assert!(waits.message().contains("waiting for the head"), "{waits}");
    c.servers[&3].advance().await?;
    c.servers[&1].advance().await?;
    assert!(c.servers[&1].status()[0].writes);

    assert_eq!(c.write(1, "k", 3, "six").await?, 3);
    assert_eq!(c.write(1, "l", 1, "new").await?, 1);
    for (key, value) in [("k", "six"), ("l", "new")] {
        assert_eq!(c.read(2, key).await?.as_deref(), Some(value));
    }
    c.kill(2);
    c.close(2).await;
    {
        let engine = ChunkEngine::open_with_config(&c.path(2), LAYOUT)?;
        let pending = engine.handle_uncommitted_chunks(&[]);
        assert_eq!(pending.len(), 1, "only the last commit was deferred");
        assert_eq!(pending[0].id, ChunkId::new("l"));
    }
    c.start(2).await?;
    // No read may miss what an earlier one has seen.
    for _ in 0..50 {
        let _ = c.servers[&2].heartbeat().await;
        let _ = c.servers[&2].advance().await;
        for node in [1, 2] {
            for (key, value) in [("k", "six"), ("l", "new")] {
                if let Ok(seen) = c.read(node, key).await {
                    assert_eq!(seen.as_deref(), Some(value), "{key} at {node}");
                }
            }
        }
    }
    c.settle().await;
    assert_eq!(c.serving().len(), 3);
    c.check("k", Some("six")).await;
    c.check("l", Some("new")).await;
    Ok(())
}
