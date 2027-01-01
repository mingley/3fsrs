//! More writes at a time than the servers in the middle of a chain forward at
//! once. Every one has to wait for its turn, and none may fail.

mod cluster;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Instant;

use cluster::*;
use threefs_core::{ChainId, ChunkId, Result, StatusCode, TargetId};
use threefs_mgmtd::Command;
use threefs_net::ServerLimits;
use threefs_proto::services::{ChainEpoch, ChunkChange, ChunkGuard, ReplaceChunk};
use threefs_storage::{TargetPath, format_target};
use tokio::task::JoinSet;

/// Does this to many chunks at once. Returns how many requests failed.
async fn all_at_once(
    pool: &Arc<Pool>,
    heads: &[(SocketAddr, ChainEpoch)],
    count: u32,
    sequence: u64,
    change: &ChunkChange,
) -> Vec<StatusCode> {
    let mut tasks = JoinSet::new();
    for n in 0..count {
        for (address, at) in heads {
            let request = ReplaceChunk {
                at: at.clone(),
                chunk: ChunkId::new(n.to_be_bytes()),
                tag: tag(1 + u128::from(n), sequence),
                flags: 0,
                guard: ChunkGuard::Any,
                change: change.clone(),
            };
            let (pool, address) = (Arc::clone(pool), *address);
            tasks.spawn(async move { pool.call(address, &request).await });
        }
    }
    let results = tasks.join_all().await;
    let failed = results.into_iter().filter_map(Result::err);
    failed.map(|error| error.code()).collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_burst_waits_for_the_middle_of_the_chain() -> Result<()> {
    let c = Cluster::new("burst", 3).await?;
    let pool = Arc::new(Pool::default());
    let heads = [(c.servers[&1].addresses().0, c.at())];
    for round in 0..6 {
        for count in [64, 200] {
            let begin = Instant::now();
            let data = ChunkChange::Put(vec![round; 1000].into());
            let sequence = u64::from(round) * 1000 + u64::from(count);
            let written = all_at_once(&pool, &heads, count, sequence, &data).await;
            let change = ChunkChange::Remove;
            let removed = all_at_once(&pool, &heads, count, sequence + 1, &change).await;
            println!(
                "{count} at once: {} writes and {} removals failed, {:?}",
                written.len(),
                removed.len(),
                begin.elapsed()
            );
            assert_eq!((written, removed), (vec![], vec![]));
        }
    }
    Ok(())
}

/// Each server passes on the writes of one chain to a server that passes on
/// those of the other chain to it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn chains_in_opposite_order_do_not_block_each_other() -> Result<()> {
    const BACK: ChainId = ChainId(2);
    for nodes in 3..=5 {
        let mut c = Cluster::new(&format!("opposite-{nodes}"), nodes).await?;
        let back = |node: u32| TargetId(u64::from(node) + 100);
        for node in 1..=nodes {
            let path = c.root.join(format!("back-{node}"));
            format_target(&path, CLUSTER, back(node), LAYOUT)?;
            let mut config = config(&c.root, node, false);
            config.targets.push(TargetPath {
                id: back(node),
                path,
            });
            // Four forwarded writes at a time.
            config.peer_limits = ServerLimits {
                connections: 16,
                slots: 24,
            };
            c.kill(node);
            c.expire().await;
            c.settle().await;
            c.start_with(config).await?;
            c.settle().await;
        }
        c.manager.apply(Command::SetChain {
            id: BACK,
            targets: (1..=nodes).rev().map(back).collect(),
        })?;
        while c.serving() != (1..=nodes).collect::<Vec<_>>() {
            c.manager.apply(Command::Rotate(CHAIN))?;
            c.settle().await;
        }
        c.settle().await;
        let version = c.manager.current().chains[&BACK].version;
        let other = ChainEpoch {
            chain: BACK,
            version,
        };
        let heads = [
            (c.servers[&1].addresses().0, c.at()),
            (c.servers[&nodes].addresses().0, other),
        ];
        let pool = Arc::new(Pool::default());
        for round in 1..=5 {
            let data = ChunkChange::Put(vec![round; 1000].into());
            let begin = Instant::now();
            let failed = all_at_once(&pool, &heads, 64, round.into(), &data).await;
            println!(
                "{nodes} members: {} failed, {:?}",
                failed.len(),
                begin.elapsed()
            );
            assert_eq!(failed, []);
        }
    }
    Ok(())
}
