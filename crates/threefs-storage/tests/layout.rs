//! Targets for chunks of different sizes in one chain and in one server.

mod cluster;

use std::fs;
use std::sync::Arc;

use bytes::Bytes;
use cluster::*;
use threefs_chunk::EngineConfig;
use threefs_core::{ChainId, ChunkId, Result, StatusCode, TargetId};
use threefs_mgmtd::Command;
use threefs_proto::services::{ChainEpoch, QueryChunk, WriteChunk};
use threefs_storage::{StorageServer, TargetPath, format_target};

const fn up_to(max_chunk: u32) -> EngineConfig {
    EngineConfig {
        max_chunk,
        regions: 9,
    }
}

/// What an image of one client channel needs besides its data.
const OVERHEAD: usize = 12 + 62;

async fn write_len(
    address: std::net::SocketAddr,
    at: ChainEpoch,
    sequence: u64,
    len: usize,
) -> Result<u32> {
    let request = WriteChunk {
        at,
        chunk: ChunkId::new("k"),
        tag: tag(1, sequence),
        flags: 0,
        offset: 0,
        data: Bytes::from(vec![b'x'; len]),
    };
    Ok(call(address, &request).await?.version.get())
}

fn code<T: std::fmt::Debug>(result: Result<T>) -> StatusCode {
    result.expect_err("expected an error").code()
}

async fn format_and_start(c: &mut Cluster, node: u32, max_chunk: u32) -> Result<()> {
    let _ = fs::remove_dir_all(c.path(node));
    let id = TargetId(node.into());
    format_target(&c.path(node), CLUSTER, id, up_to(max_chunk))?;
    c.start(node).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_smallest_maximum_limits_a_chain_and_smaller_ones_cannot_join() -> Result<()> {
    let clock = ManualClock::default();
    let mut c = Cluster {
        root: scratch("slots"),
        manager: Arc::new(Manager::new(clock.clone(), LEASE)),
        clock,
        servers: Default::default(),
    };
    for (node, max_chunk) in [(1, 16384), (2, 4096), (3, 8192)] {
        format_and_start(&mut c, node, max_chunk).await?;
    }
    c.manager.apply(Command::SetChain {
        id: CHAIN,
        targets: (1..=3).map(TargetId).collect(),
    })?;
    c.settle().await;

    let head = c.servers[&1].addresses().0;
    let fits = 4096 - OVERHEAD;
    let refused = write_len(head, c.at(), 1, fits + 1).await;
    assert_eq!(code(refused), StatusCode::InvalidArgument);
    // No member has staged anything.
    for server in c.servers.values() {
        let query = QueryChunk {
            chain: CHAIN,
            chunk: ChunkId::new("k"),
        };
        let state = call(server.addresses().0, &query).await;
        assert_eq!(code(state), StatusCode::NotFound);
    }
    assert_eq!(write_len(head, c.at(), 1, fits).await?, 1);

    // The limit follows the members.
    c.kill(2);
    c.expire().await;
    c.settle().await;
    let fits = 8192 - OVERHEAD;
    assert_eq!(write_len(head, c.at(), 2, fits).await?, 2);
    let refused = write_len(head, c.at(), 3, fits + 1).await;
    assert_eq!(code(refused), StatusCode::InvalidArgument);

    // The returning target cannot hold what the others do now. It leaves,
    // and the chain goes on.
    c.start(2).await?;
    for _ in 0..20 {
        let _ = c.round().await;
        c.servers[&2].check_disks().await?;
    }
    assert_eq!(c.serving(), [1, 3]);
    let trouble = c.servers[&2].status().remove(0).trouble.unwrap();
    assert!(trouble.message().contains("up to 4096"), "{trouble}");
    assert_eq!(write_len(head, c.at(), 3, 100).await?, 3);

    c.kill(2);
    format_and_start(&mut c, 2, 8192).await?;
    c.settle().await;
    assert_eq!(c.serving(), [1, 3, 2]);
    assert_eq!(write_len(head, c.at(), 4, fits).await?, 4);
    let (text, at) = ("x".repeat(2048), c.at());
    for server in c.servers.values() {
        let value = read(server.addresses().0, at.clone(), "k").await?;
        assert_eq!(value.as_deref(), Some(&text[..]));
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn targets_of_one_server_have_their_own_layouts() -> Result<()> {
    let root = scratch("two-layouts");
    let clock = ManualClock::default();
    let manager = Arc::new(Manager::new(clock.clone(), LEASE));
    let mut config = config(&root, 1, false);
    config.targets = [(1, 4096), (2, 16384)]
        .into_iter()
        .map(|(id, max_chunk)| {
            let path = root.join(id.to_string());
            format_target(&path, CLUSTER, TargetId(id), up_to(max_chunk))?;
            Ok(TargetPath {
                id: TargetId(id),
                path,
            })
        })
        .collect::<Result<_>>()?;
    let server = StorageServer::start(config, Arc::clone(&manager), Arc::new(clock)).await?;
    for id in [1, 2] {
        manager.apply(Command::SetChain {
            id: ChainId(id),
            targets: vec![TargetId(id.into())],
        })?;
    }
    server.heartbeat().await?;
    while !server.advance().await? {
        server.heartbeat().await?;
    }
    let at = |id| ChainEpoch {
        chain: ChainId(id),
        version: manager.current().chains[&ChainId(id)].version,
    };
    let address = server.addresses().0;
    let refused = write_len(address, at(1), 1, 5000).await;
    assert_eq!(code(refused), StatusCode::InvalidArgument);
    assert_eq!(write_len(address, at(2), 1, 5000).await?, 1);
    server.shutdown().await?;
    fs::remove_dir_all(root)?;
    Ok(())
}
