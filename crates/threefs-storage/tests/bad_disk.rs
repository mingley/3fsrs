//! Disks that report errors without failing completely.
#![cfg(feature = "fault-injection")]

mod cluster;

use std::sync::Arc;
use std::time::Duration;

use cluster::*;
use threefs_core::{ChunkId, Result, StatusCode, TargetId};
use threefs_proto::services::{ChunkRange, ReadChunks};
use threefs_storage::{ClientConfig, StorageClient, WriteFault};

fn code<T: std::fmt::Debug>(result: Result<T>) -> StatusCode {
    result.unwrap_err().code()
}

async fn fail_reads(c: &Cluster, node: u32, key: &str) -> Result<()> {
    let target = TargetId(node.into());
    c.servers[&node]
        .fail_reads(target, &ChunkId::new(key))
        .await
}

fn trouble(c: &Cluster, node: u32) -> String {
    let trouble = c.servers[&node].status().remove(0).trouble;
    trouble.map(|error| error.to_string()).unwrap_or_default()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn clients_read_around_an_unreadable_chunk() -> Result<()> {
    let c = Cluster::new("unreadable", 3).await?;
    c.write(1, "a", 1, "old").await?;
    fail_reads(&c, 2, "a").await?;
    assert_eq!(code(c.read(2, "a").await), StatusCode::ChecksumMismatch);
    let client = StorageClient::new(Arc::clone(&c.manager), ClientConfig::default())?;
    for _ in 0..6 {
        let request = ReadChunks {
            at: c.at(),
            ranges: vec![ChunkRange {
                chunk: ChunkId::new("a"),
                offset: 0,
                len: 9,
            }],
        };
        let reply = client.call(request, Duration::from_secs(5)).await?;
        assert_eq!(reply.values[0].as_deref(), Some(&b"old"[..]));
    }
    c.servers[&2].check_chunks().await?;
    assert_eq!(c.serving(), [1, 2, 3], "one chunk costs no disk");
    c.write(1, "a", 2, "new").await?;
    c.check("a", Some("new")).await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_disk_with_many_unreadable_chunks_leaves_and_returns() -> Result<()> {
    let mut c = Cluster::new("dying", 3).await?;
    let keys: Vec<_> = (0..16).map(|n| format!("k{n}")).collect();
    for (n, key) in keys.iter().enumerate() {
        c.write(1, key, 1, "one").await?;
        assert_eq!(c.serving().len(), 3, "after {n}");
        fail_reads(&c, 3, key).await?;
        assert_eq!(code(c.read(3, key).await), StatusCode::ChecksumMismatch);
        let _ = c.servers[&3].check_chunks().await;
    }
    assert_eq!(c.serving(), [1, 2]);
    assert!(trouble(&c, 3).contains("16 chunks were damaged"));
    c.settle_except(3).await;
    c.write(1, "k0", 2, "two").await?;

    c.kill(3);
    c.start(3).await?;
    c.settle().await;
    assert_eq!(c.serving().len(), 3);
    c.check("k0", Some("two")).await;
    c.check("k1", Some("one")).await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_disk_that_does_not_accept_a_write_leaves_at_once() -> Result<()> {
    for (node, fault) in [
        (1, WriteFault::Broken),
        (2, WriteFault::ReadOnly),
        (3, WriteFault::Broken),
    ] {
        let c = Cluster::new(&format!("unwritable{node}"), 3).await?;
        c.write(1, "a", 1, "old").await?;
        c.servers[&node].fail_writes(TargetId(node.into()), Some(fault))?;
        assert_eq!(
            code(c.write(1, "a", 2, "new").await),
            StatusCode::Unavailable
        );
        c.servers[&node].check_chunks().await?;
        assert!(trouble(&c, node).contains("cannot write"));
        assert!(!c.serving().contains(&node));
        c.settle_except(node).await;
        let head = c.serving()[0];
        assert_eq!(c.write(head, "a", 2, "new").await?, 2);
        c.check("a", Some("new")).await;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_last_disk_stays_whatever_it_does() -> Result<()> {
    let c = Cluster::new("last", 1).await?;
    for n in 0..20 {
        let key = format!("k{n}");
        c.write(1, &key, 1, "one").await?;
        fail_reads(&c, 1, &key).await?;
        assert_eq!(code(c.read(1, &key).await), StatusCode::ChecksumMismatch);
    }
    c.write(1, "good", 1, "one").await?;
    c.servers[&1].fail_writes(TargetId(1), Some(WriteFault::ReadOnly))?;
    assert_eq!(
        code(c.write(1, "good", 2, "two").await),
        StatusCode::Unavailable
    );
    let failed = c.servers[&1].check_chunks().await;
    assert_eq!(code(failed), StatusCode::ChecksumMismatch);
    c.settle().await;
    c.check("good", Some("one")).await;
    Ok(())
}
