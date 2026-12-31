//! The networked API for guards, seals, versions and listings, and listings
//! that continue while replicas fail and return.

mod cluster;

use std::collections::BTreeMap;
use std::fs;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use cluster::*;
use threefs_core::{ChunkId, ChunkVer, Result, StatusCode, TargetId};
use threefs_proto::services::{
    ChainEpoch, ChunkChange, ChunkContent, ChunkGuard, ChunkRange, ChunkRow, ChunkSummary,
    ChunkVersion, ChunksListed, ListChunks, QueryChunk, ReadVersions, WriteChunk,
};
use threefs_storage::{MAX_LIST_ROWS, format_target};

fn code<T: std::fmt::Debug>(result: Result<T>) -> StatusCode {
    result.unwrap_err().code()
}

fn version(version: u32) -> ChunkGuard {
    ChunkGuard::Version(ChunkVer(version))
}

fn everything(at: ChainEpoch) -> ListChunks {
    ListChunks {
        at,
        prefix: Bytes::new(),
        after: None,
        limit: MAX_LIST_ROWS,
        tombstones: false,
        reverse: false,
        peek: None,
    }
}

fn row(name: &str, version: u32, summary: ChunkSummary) -> ChunkRow {
    ChunkRow {
        chunk: ChunkId::new(name),
        version: ChunkVer(version),
        summary,
        unverified: Bytes::new(),
    }
}

impl Cluster {
    fn address(&self, node: u32) -> SocketAddr {
        self.servers[&node].addresses().0
    }

    async fn list(&self, node: u32, request: &ListChunks) -> Result<ChunksListed> {
        call(self.address(node), request).await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn guards_seals_and_versions_reach_clients_unchanged() -> Result<()> {
    let c = Cluster::new("api", 3).await?;
    let head = c.address(1);
    let put = |data: &'static str| ChunkChange::Put(data.into());
    let run = |key, sequence, guard, op| update(head, c.at(), key, sequence, guard, op);
    assert_eq!(run("a", 1, ChunkGuard::Absent, put("long value")).await?, 1);
    for (guard, sequence) in [(ChunkGuard::Absent, 2), (version(0), 2), (version(2), 2)] {
        let refused = run("a", sequence, guard, put("bad")).await;
        assert_eq!(code(refused), StatusCode::PreconditionFailed);
    }
    // A failed guard uses up no sequence number. A retry needs the same guard.
    for _ in 0..2 {
        assert_eq!(run("a", 2, version(1), put("short")).await?, 2);
    }
    let reused = run("a", 2, version(2), put("short")).await;
    assert_eq!(code(reused), StatusCode::InvalidArgument);
    let descriptor = Bytes::from_static(b"stub");
    let seal = ChunkChange::Seal(descriptor.clone());
    assert_eq!(run("b", 1, version(0), seal).await?, 1);
    let refused = run("b", 2, ChunkGuard::Any, ChunkChange::Truncate(9)).await;
    assert_eq!(code(refused), StatusCode::InvalidArgument);
    let oversized = ChunkChange::Seal(vec![0; 4097].into());
    let refused = run("b", 2, ChunkGuard::Any, oversized).await;
    assert_eq!(code(refused), StatusCode::InvalidArgument);
    assert_eq!(run("c", 1, version(0), ChunkChange::Remove).await?, 1);
    let resize = ChunkChange::Resize(3);
    assert_eq!(run("d", 1, ChunkGuard::Any, resize).await?, 1);
    for node in [2, 3] {
        let refused = update(c.address(node), c.at(), "a", 9, version(2), put("bad")).await;
        assert_eq!(code(refused), StatusCode::VersionMismatch);
    }

    let read = ReadVersions {
        at: c.at(),
        flags: 0,
        ranges: ["a", "b", "c", "d", "e"]
            .map(|key| ChunkRange {
                chunk: ChunkId::new(key),
                offset: 1,
                len: 9,
            })
            .to_vec(),
    };
    let value = |version, content| ChunkVersion {
        version: ChunkVer(version),
        content,
    };
    let data = |data: &'static [u8]| ChunkContent::Data(data.into());
    let sealed = descriptor.clone();
    let values = [
        value(2, data(b"hort")),
        value(1, ChunkContent::Sealed(sealed)),
        value(1, ChunkContent::Absent),
        value(1, data(b"\0\0")),
        value(0, ChunkContent::Absent),
    ];
    let mut rows = vec![
        row("a", 2, ChunkSummary::Data(5)),
        row("b", 1, ChunkSummary::Sealed(descriptor)),
        row("c", 1, ChunkSummary::Removed),
        row("d", 1, ChunkSummary::Data(3)),
    ];
    for node in 1..=3 {
        assert_eq!(call(c.address(node), &read).await?.values, values);
        let query = QueryChunk {
            chain: CHAIN,
            chunk: ChunkId::new("b"),
        };
        assert_eq!(call(c.address(node), &query).await?.size, 4);
        let all = ListChunks {
            tombstones: true,
            ..everything(c.at())
        };
        let page = c.list(node, &all).await?;
        assert_eq!((&page.rows, page.next), (&rows, None));
        let last = ListChunks {
            limit: 1,
            reverse: true,
            after: Some(ChunkId::new("d")),
            ..everything(c.at())
        };
        let page = c.list(node, &last).await?;
        assert_eq!(page.rows, rows[1..2]);
        assert_eq!(page.next, Some(ChunkId::new("b")));
    }
    rows.remove(2);
    assert_eq!(c.list(2, &everything(c.at())).await?.rows, rows);
    for peek in [0, 3] {
        let survey = ListChunks {
            peek: Some(peek),
            ..everything(c.at())
        };
        let mut found = c.list(1, &survey).await?.rows;
        for row in &mut found {
            let start = std::mem::take(&mut row.unverified);
            let len = match row.summary {
                ChunkSummary::Data(len) => len.min(peek),
                _ => 0,
            };
            assert_eq!(start.len(), len as usize);
        }
        assert_eq!(found, rows);
    }
    let good = everything(c.at());
    for bad in [
        ListChunks {
            limit: 0,
            ..good.clone()
        },
        ListChunks {
            limit: MAX_LIST_ROWS + 1,
            ..good.clone()
        },
        ListChunks {
            prefix: "a".into(),
            after: Some(ChunkId::new("b")),
            ..good.clone()
        },
        ListChunks {
            peek: Some(threefs_storage::MAX_PEEK + 1),
            ..good.clone()
        },
    ] {
        assert_eq!(code(c.list(2, &bad).await), StatusCode::InvalidArgument);
    }
    let mut stale = good;
    stale.at.version.0 += 1;
    assert_eq!(code(c.list(2, &stale).await), StatusCode::VersionMismatch);
    // Without a lease there is no answer either.
    c.manager.isolate(2, true);
    c.clock.pass(LEASE);
    let refused = c.list(2, &everything(c.at())).await;
    assert_eq!(code(refused), StatusCode::NotAdmitted);
    Ok(())
}

/// Large descriptors fill a page before the row limit does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replies_are_bounded_by_bytes() -> Result<()> {
    let c = Cluster::new("bytes", 1).await?;
    let descriptor = Bytes::from(vec![7; 3000]);
    let name = |n: u32| format!("{n:03}{}", "x".repeat(3000));
    for n in 0..200 {
        let op = ChunkChange::Seal(descriptor.clone());
        update(c.address(1), c.at(), &name(n), 1, ChunkGuard::Any, op).await?;
    }
    let mut request = everything(c.at());
    let mut seen = Vec::new();
    let mut pages = 0;
    loop {
        let page = c.list(1, &request).await?;
        assert!(page.rows.len() * 6000 < (1 << 20) + 8192);
        seen.extend(page.rows);
        pages += 1;
        request.after = page.next;
        if request.after.is_none() {
            break;
        }
    }
    assert_eq!(pages, 2);
    let expected: Vec<_> = (0..200)
        .map(|n| {
            let descriptor = descriptor.clone();
            row(&name(n), 1, ChunkSummary::Sealed(descriptor))
        })
        .collect();
    assert!(seen == expected);
    Ok(())
}

/// The replica that feeds a returning one keeps intents and still answers for
/// others, but not for writes that a lost tail may have shown to readers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_feeding_tail_lists_no_version_that_was_superseded() -> Result<()> {
    let mut c = Cluster::new("feeding", 3).await?;
    c.write(1, "k", 1, "old").await?;
    c.write(1, "l", 1, "old").await?;
    c.kill(3);
    assert!(c.write(1, "k", 2, "new").await.is_err());
    c.expire().await;
    c.start(3).await?;
    c.servers[&3].heartbeat().await?;
    let _ = c.servers[&3].advance().await;
    assert!(c.route().syncing().is_some());
    let rows =
        |version| [("k", version), ("l", 1)].map(|(key, v)| row(key, v, ChunkSummary::Data(3)));
    let mut refused = 0;
    for node in [2, 1, 3, 2] {
        c.servers[&node].heartbeat().await?;
        let _ = c.servers[&node].advance().await;
        for asked in 1..=3 {
            match c.list(asked, &everything(c.at())).await {
                Ok(page) => assert_eq!(page.rows, rows(2), "{asked} after {node}"),
                Err(error) => {
                    refused += 1;
                    let known = [
                        StatusCode::NotAdmitted,
                        StatusCode::Unavailable,
                        StatusCode::VersionMismatch,
                    ];
                    assert!(known.contains(&error.code()), "{asked}: {error}");
                }
            }
        }
    }
    assert!(refused > 0);
    c.settle().await;
    assert_eq!(c.serving(), [1, 2, 3]);
    for node in 1..=3 {
        assert_eq!(c.list(node, &everything(c.at())).await?.rows, rows(2));
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_listing_resumes_at_another_replica_after_a_failover() -> Result<()> {
    for dead in 1..=3 {
        for reverse in [false, true] {
            let mut c = Cluster::new(&format!("resume{dead}{reverse}"), 3).await?;
            for n in 0..9 {
                c.write(1, &format!("k{n}"), 1, "old").await?;
            }
            let mut request = ListChunks {
                limit: 4,
                reverse,
                ..everything(c.at())
            };
            let first = c.list(dead, &request).await?;
            assert_eq!(first.rows.len(), 4);
            c.kill(dead);
            // Not acknowledged, but the head holds it if it survives.
            let _ = c.write(1 + u32::from(dead == 1), "k4", 2, "new").await;
            c.expire().await;
            c.settle().await;
            request.after = first.next.clone();
            let node = c.serving()[1];
            assert_eq!(
                code(c.list(node, &request).await),
                StatusCode::VersionMismatch
            );
            let written = c.write(c.serving()[0], "k4", 2, "new").await?;
            assert_eq!(written, 2);
            request.at = c.at();
            request.limit = MAX_LIST_ROWS;
            let rest = c.list(node, &request).await?;
            assert!(rest.next.is_none());
            let mut seen = first.rows;
            seen.extend(rest.rows);
            if reverse {
                seen.reverse();
            }
            let expected: Vec<_> = (0..9)
                .map(|n| {
                    let version = 1 + u32::from(n == 4);
                    row(&format!("k{n}"), version, ChunkSummary::Data(3))
                })
                .collect();
            assert_eq!(seen, expected);
        }
    }
    Ok(())
}

/// Clients list everything over and over, in both directions and at every
/// serving replica, while others write and a blank disk is filled.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn listings_during_a_catch_up_miss_no_acknowledged_write() -> Result<()> {
    const KEYS: u64 = 300;
    let mut c = Cluster::new("catchup-list", 3).await?;
    let acknowledged = Arc::new(Mutex::new(BTreeMap::new()));
    for key in 0..KEYS {
        let name = format!("k{key:03}");
        c.write(1, &name, 1, "a").await?;
        acknowledged.lock().unwrap().insert(name, 1);
    }
    c.kill(3);
    c.expire().await;
    c.settle().await;
    fs::remove_dir_all(c.path(3))?;
    format_target(&c.path(3), CLUSTER, TargetId(3), LAYOUT)?;
    c.start(3).await?;

    let stop = Arc::new(AtomicBool::new(false));
    let during = Arc::new(AtomicUsize::new(0));
    let finished = Arc::new(AtomicUsize::new(0));
    let pool = Arc::new(Pool::default());
    let mut tasks = tokio::task::JoinSet::new();
    for lane in 0..3 {
        let (manager, stop) = (Arc::clone(&c.manager), Arc::clone(&stop));
        let pool = Arc::clone(&pool);
        let acknowledged = Arc::clone(&acknowledged);
        tasks.spawn(async move {
            let mut key = lane;
            while !stop.load(Ordering::SeqCst) {
                key = (key + 21) % (KEYS + 60);
                let name = format!("k{key:03}");
                let known = acknowledged.lock().unwrap().get(&name).copied();
                let next = known.unwrap_or(0) + 1;
                loop {
                    let route = manager.current().chains[&CHAIN].clone();
                    let at = ChainEpoch {
                        chain: CHAIN,
                        version: route.version,
                    };
                    let head = route.serving().next().unwrap().client;
                    let request = WriteChunk {
                        at,
                        chunk: ChunkId::new(name.as_str()),
                        tag: tag(1, next.into()),
                        flags: 0,
                        offset: 0,
                        data: "b".into(),
                    };
                    match pool.call(head, &request).await {
                        Ok(reply) => break assert_eq!(reply.version.get(), next),
                        Err(_) => tokio::task::yield_now().await,
                    }
                }
                acknowledged.lock().unwrap().insert(name, next);
            }
        });
    }
    for lane in 0..4_usize {
        let (manager, stop) = (Arc::clone(&c.manager), Arc::clone(&stop));
        let pool = Arc::clone(&pool);
        let acknowledged = Arc::clone(&acknowledged);
        let (during, finished) = (Arc::clone(&during), Arc::clone(&finished));
        tasks.spawn(async move {
            while !stop.load(Ordering::SeqCst) {
                let floor = acknowledged.lock().unwrap().clone();
                let mut seen = BTreeMap::new();
                let mut after = None;
                loop {
                    let route = manager.current().chains[&CHAIN].clone();
                    let request = ListChunks {
                        after: after.clone(),
                        limit: 100,
                        reverse: lane % 2 == 1,
                        ..everything(ChainEpoch {
                            chain: CHAIN,
                            version: route.version,
                        })
                    };
                    let members: Vec<_> = route.serving().collect();
                    let member = members[(lane / 2 + seen.len()) % members.len()];
                    let page = match pool.call(member.client, &request).await {
                        Ok(page) => page,
                        Err(error) => {
                            let known = [
                                StatusCode::NotAdmitted,
                                StatusCode::Unavailable,
                                StatusCode::VersionMismatch,
                            ];
                            assert!(known.contains(&error.code()), "{error}");
                            tokio::task::yield_now().await;
                            continue;
                        }
                    };
                    if route.syncing().is_some() {
                        during.fetch_add(1, Ordering::SeqCst);
                    }
                    for row in page.rows {
                        assert_eq!(row.summary, ChunkSummary::Data(1));
                        let name = String::from_utf8(row.chunk.as_bytes().to_vec()).unwrap();
                        assert!(seen.insert(name, row.version.get()).is_none());
                    }
                    after = page.next;
                    if after.is_none() {
                        break;
                    }
                }
                for (name, version) in floor {
                    assert!(seen.get(&name) >= Some(&version), "{name} at {version}");
                }
                finished.fetch_add(1, Ordering::SeqCst);
            }
        });
    }
    c.settle().await;
    assert_eq!(c.serving(), [1, 2, 3]);
    stop.store(true, Ordering::SeqCst);
    while let Some(result) = tasks.join_next().await {
        result.unwrap();
    }
    assert!(
        during.load(Ordering::SeqCst) > 0,
        "no page during the catch-up"
    );
    assert!(finished.load(Ordering::SeqCst) > 0);
    // Everybody agrees in the end.
    let expected = c.list(1, &everything(c.at())).await?;
    for node in [2, 3] {
        assert_eq!(c.list(node, &everything(c.at())).await?, expected);
    }
    Ok(())
}
