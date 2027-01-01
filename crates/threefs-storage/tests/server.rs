//! Storage servers over real TCP with a simulated clock. Leases only run out
//! when a test says so.

mod cluster;

use std::fs;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use cluster::*;
use threefs_core::{ChunkId, ChunkVer, Result, StatusCode, TargetId};
use threefs_mgmtd::Command;
use threefs_net::{TcpTransport, Transport};
use threefs_proto::services::{
    ChainEpoch, ChunkAccess, ChunkChange, ChunkContent, ChunkGuard, ChunkRange, ChunkRow,
    ChunkSummary, ChunkVersion, ExtendChunk, ListAccesses, ListChunks, QueryChunk, QueryEpoch,
    ReadChunks, ReadVersions, RemoveChunk, ReplaceChunk, TruncateChunk, WriteChunk,
};
use threefs_proto::{MessagePacket, ServiceId};
use threefs_storage::{StorageServer, format_target};

fn code<T>(result: Result<T>) -> StatusCode {
    match result {
        Ok(_) => panic!("expected an error"),
        Err(error) => error.code(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_replica_serves_and_misdirected_requests_change_nothing() -> Result<()> {
    let c = Cluster::new("basic", 3).await?;
    assert_eq!(c.serving(), [1, 2, 3]);
    assert_eq!(c.write(1, "k", 1, "one").await?, 1);
    c.check("k", Some("one")).await;
    c.check("absent", None).await;

    for node in [2, 3] {
        let refused = c.write(node, "k", 2, "bad").await;
        assert_eq!(code(refused), StatusCode::VersionMismatch);
    }
    for version in [0, 2, 9] {
        let at = ChainEpoch {
            version: threefs_core::ChainVersion(version),
            ..c.at()
        };
        for node in 1..=3 {
            let address = c.servers[&node].addresses().0;
            let refused = write(address, at.clone(), "k", 2, "bad").await;
            assert_eq!(code(refused), StatusCode::VersionMismatch);
            let refused = read(address, at.clone(), "k").await;
            assert_eq!(code(refused), StatusCode::VersionMismatch);
        }
    }
    let other = ChainEpoch {
        chain: threefs_core::ChainId(5),
        ..c.at()
    };
    let head = c.servers[&1].addresses().0;
    assert_eq!(
        code(read(head, other, "k").await),
        StatusCode::VersionMismatch
    );
    // The client port knows neither replication nor peer control.
    let transport = TcpTransport::connect(threefs_core::NodeId(9), threefs_core::NodeId(1), head);
    let transport = transport.await?;
    for method in 100..=116 {
        let packet = MessagePacket::request(ServiceId::Storage, method, 1, Bytes::new());
        let refused = transport.call(threefs_core::NodeId(1), packet).await;
        assert_eq!(code(refused), StatusCode::Unimplemented);
    }
    // A reused port can send clients to the replication port of another
    // process. They have to look for the right one.
    let peer = c.servers[&1].addresses().1;
    let lost = read(peer, c.at(), "k").await;
    assert_eq!(code(lost), StatusCode::VersionMismatch);
    let query = QueryEpoch { at: c.at() };
    assert_eq!(code(call(head, &query).await), StatusCode::Unimplemented);
    c.check("k", Some("one")).await;

    let (chunk, flags) = (ChunkId::new("k"), 0);
    let version = call(
        head,
        &WriteChunk {
            at: c.at(),
            chunk: chunk.clone(),
            tag: tag(1, 2),
            flags,
            offset: 5,
            data: Bytes::from_static(b"!"),
        },
    )
    .await?;
    assert_eq!(version.version.get(), 2);
    c.check("k", Some("one\0\0!")).await;
    let truncate = TruncateChunk {
        at: c.at(),
        chunk: chunk.clone(),
        tag: tag(1, 3),
        flags,
        len: 2,
    };
    for _ in 0..2 {
        assert_eq!(call(head, &truncate).await?.version.get(), 3);
    }
    // The same identity for another operation is a client error.
    let reused = TruncateChunk {
        len: 1,
        ..truncate.clone()
    };
    assert_eq!(code(call(head, &reused).await), StatusCode::InvalidArgument);
    let extend = ExtendChunk {
        at: c.at(),
        chunk: chunk.clone(),
        tag: tag(1, 4),
        flags,
        len: 3,
    };
    call(head, &extend).await?;
    c.check("k", Some("on\0")).await;
    for node in 1..=3 {
        let query = QueryChunk {
            chain: CHAIN,
            chunk: chunk.clone(),
        };
        let state = call(c.servers[&node].addresses().0, &query).await?;
        assert_eq!((state.committed.get(), state.updated.get()), (4, 4));
        assert_eq!(state.size, 3);
        assert_eq!(state.crc32c, threefs_core::crc32c(b"on\0"));
    }
    let remove = RemoveChunk {
        at: c.at(),
        chunk,
        tag: tag(1, 5),
        flags,
    };
    assert_eq!(call(head, &remove).await?.version.get(), 5);
    c.check("k", None).await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn guarded_replacements_are_listed_with_their_versions() -> Result<()> {
    let c = Cluster::new("guarded", 3).await?;
    let clients = [1, 2, 3].map(|node| c.servers[&node].addresses().0);
    let replace = |key: &str, sequence, guard, change| ReplaceChunk {
        at: c.at(),
        chunk: ChunkId::new(key),
        tag: tag(1, sequence),
        flags: 0,
        guard,
        change,
    };
    let bytes = |text: &'static str| Bytes::from_static(text.as_bytes());
    let steps = [
        (
            "a",
            1,
            ChunkGuard::Absent,
            ChunkChange::Put(bytes("long value")),
        ),
        (
            "a",
            2,
            ChunkGuard::Version(ChunkVer(1)),
            ChunkChange::Put(bytes("short")),
        ),
        (
            "b",
            1,
            ChunkGuard::Any,
            ChunkChange::Seal(bytes("elsewhere")),
        ),
        (
            "c",
            1,
            ChunkGuard::Version(ChunkVer(0)),
            ChunkChange::Remove,
        ),
    ];
    for (key, sequence, guard, change) in steps {
        let request = replace(key, sequence, guard, change);
        for client in &clients[1..] {
            let refused = call(*client, &request).await;
            assert_eq!(code(refused), StatusCode::VersionMismatch);
        }
        // The second call finds the receipt, although the guard fails by then.
        for _ in 0..2 {
            assert_eq!(
                u64::from(call(clients[0], &request).await?.version.get()),
                sequence
            );
        }
    }
    for guard in [ChunkGuard::Absent, ChunkGuard::Version(ChunkVer(1))] {
        let request = replace("a", 3, guard, ChunkChange::Remove);
        let refused = call(clients[0], &request).await;
        assert_eq!(code(refused), StatusCode::PreconditionFailed);
    }

    let range = |key: &str| ChunkRange {
        chunk: ChunkId::new(key),
        offset: 1,
        len: 2,
    };
    let mut read = ReadVersions {
        at: c.at(),
        flags: 0,
        ranges: ["a", "b", "c", "d"].map(range).into(),
    };
    let mut list = ListChunks {
        at: c.at(),
        prefix: Bytes::new(),
        after: None,
        limit: 10,
        tombstones: true,
        reverse: false,
        peek: None,
    };
    for (flags, client) in [0, ReadVersions::BACKGROUND, 0].into_iter().zip(clients) {
        read.flags = flags;
        let values = call(client, &read).await?.values;
        let expected = [
            (2, ChunkContent::Data(bytes("ho"))),
            (1, ChunkContent::Sealed(bytes("elsewhere"))),
            (1, ChunkContent::Absent),
            (0, ChunkContent::Absent),
        ];
        let expected = expected.map(|(version, content)| ChunkVersion {
            version: ChunkVer(version),
            content,
        });
        assert_eq!(values, expected);

        let page = call(client, &list).await?;
        let expected = [
            ("a", 2, ChunkSummary::Data(5)),
            ("b", 1, ChunkSummary::Sealed(bytes("elsewhere"))),
            ("c", 1, ChunkSummary::Removed),
        ];
        let expected = expected.map(|(key, version, summary)| ChunkRow {
            chunk: ChunkId::new(key),
            version: ChunkVer(version),
            summary,
            unverified: Bytes::new(),
        });
        assert_eq!((page.rows, page.next), (expected.into(), None));
    }
    read.flags = ReadVersions::BACKGROUND | 2;
    let refused = call(clients[1], &read).await;
    assert_eq!(code(refused), StatusCode::InvalidArgument);
    list.at.version = threefs_core::ChainVersion(9);
    let refused = call(clients[1], &list).await;
    assert_eq!(code(refused), StatusCode::VersionMismatch);
    Ok(())
}

/// Interrupt a write at each possible depth, then lose one more server. The
/// survivors must agree on the outcome and a retry must not apply it again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_interrupted_by_any_crash_is_applied_once() -> Result<()> {
    for (case, dead) in [&[1][..], &[2], &[3], &[3, 1], &[3, 2], &[2, 1], &[2, 3]]
        .into_iter()
        .enumerate()
    {
        let mut c = Cluster::new(&format!("crash{case}"), 3).await?;
        assert_eq!(c.write(1, "k", 1, "old").await?, 1);
        assert_eq!(c.write(1, "other", 1, "old").await?, 1);
        c.kill(dead[0]);
        if dead[0] != 1 {
            // Staged at the head, and at the middle if that is still alive.
            let failed = c.write(1, "k", 2, "new").await;
            assert_eq!(code(failed), StatusCode::Unavailable);
            // Nobody may return either value while the tail is unknown.
            assert!(c.read(1, "k").await.is_err() || dead[0] == 2);
        }
        for node in &dead[1..] {
            c.kill(*node);
        }
        assert_eq!(c.expire().await.len(), dead.len());
        c.settle().await;
        let head = c.serving()[0];
        assert!(!dead.contains(&head));
        c.check("other", Some("old")).await;
        // The head finishes what it staged. Losing the only copy of an
        // unacknowledged write is fine too.
        let staged = dead[0] == 3 || (dead[0] == 2 && head == 1);
        c.check("k", Some(if staged { "new" } else { "old" })).await;
        assert_eq!(c.write(head, "k", 2, "new").await?, 2, "case {case}");
        c.check("k", Some("new")).await;
        assert_eq!(c.write(head, "k", 3, "end").await?, 3);

        // The lost servers catch up and serve again.
        for &node in dead {
            c.start(node).await?;
        }
        c.settle().await;
        assert_eq!(c.serving().len(), 3);
        c.check("k", Some("end")).await;
        c.check("other", Some("old")).await;
        let head = c.serving()[0];
        assert_eq!(c.write(head, "k", 4, "all").await?, 4);
        c.check("k", Some("all")).await;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_writes_survive_the_loss_of_each_role() -> Result<()> {
    const KEYS: usize = 12;
    for dead in 1..=3 {
        let mut c = Cluster::new(&format!("load{dead}"), 3).await?;
        let address = c.servers[&1].addresses().0;
        let at = c.at();
        let mut tasks = tokio::task::JoinSet::new();
        for key in 0..KEYS {
            let at = at.clone();
            tasks.spawn(async move {
                let mut acknowledged = 0;
                loop {
                    let next = acknowledged + 1;
                    let data = format!("{next:06}");
                    match write(address, at.clone(), &format!("k{key}"), next, &data).await {
                        Ok(version) => assert_eq!(u64::from(version), next),
                        Err(_) => return (key, acknowledged),
                    }
                    acknowledged = next;
                }
            });
        }
        tokio::time::sleep(Duration::from_millis(60)).await;
        c.kill(dead);
        let mut done = Vec::new();
        while let Some(result) = tasks.join_next().await {
            done.push(result.unwrap());
        }
        assert_eq!(c.expire().await.len(), 1);
        c.settle().await;
        let head = c.serving()[0];
        for (key, acknowledged) in done {
            let (key, next) = (format!("k{key}"), acknowledged + 1);
            let value = c.read(head, &key).await?.map(|v| v.parse::<u64>().unwrap());
            let value = value.unwrap_or(0);
            assert!((acknowledged..=next).contains(&value), "{key}: {value}");
            let data = format!("{next:06}");
            assert_eq!(u64::from(c.write(head, &key, next, &data).await?), next);
            c.check(&key, Some(&data)).await;
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_isolated_server_stops_before_its_successors_start() -> Result<()> {
    for lost in 1..=3 {
        let c = Cluster::new(&format!("isolated{lost}"), 3).await?;
        c.write(1, "k", 1, "old").await?;
        let (before, address) = (c.at(), c.servers[&lost].addresses().0);
        c.manager.isolate(lost, true);
        c.clock.pass(LEASE - 1);
        for (&node, server) in &c.servers {
            assert_eq!(server.heartbeat().await.is_ok(), node != lost);
        }
        // Valid up to the last moment, counted from the last heartbeat sent.
        assert_eq!(
            read(address, before.clone(), "k").await?.as_deref(),
            Some("old")
        );
        c.clock.pass(1);
        for _ in 0..2 {
            let refused = read(address, before.clone(), "k").await;
            assert_eq!(code(refused), StatusCode::NotAdmitted);
            let refused = write(address, before.clone(), "k", 2, "bad").await;
            assert_eq!(code(refused), StatusCode::NotAdmitted);
            // An expired replica does not acknowledge replication either. Its
            // refusal is harmless, but the head has already staged the write.
            if lost != 1 {
                let stuck = c.write(1, "stuck", 1, "new").await;
                assert_eq!(code(stuck), StatusCode::Unavailable);
            }
            assert!(c.manager.expire().is_empty(), "drift margin");
        }
        c.clock.pass(MARGIN);
        assert_eq!(c.manager.expire().len(), 1);
        c.manager.isolate(lost, false);
        let old = &c.servers[&lost];
        for (node, server) in &c.servers {
            if *node != lost {
                server.heartbeat().await?;
            }
        }
        for _ in 0..3 {
            for (node, server) in &c.servers {
                if *node != lost {
                    let _ = server.advance().await;
                }
            }
        }
        let head = c.serving()[0];
        c.write(head, "k", 2, "new").await?;
        // A new lease must not bring the old chain version back to life.
        old.heartbeat().await?;
        let refused = read(address, before.clone(), "k").await;
        assert_eq!(code(refused), StatusCode::NotAdmitted);
        c.settle().await;
        assert_eq!(c.serving().len(), 3);
        c.check("k", Some("new")).await;
        let refused = read(address, before, "k").await;
        assert_eq!(code(refused), StatusCode::VersionMismatch);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restarts_recover_from_disk_and_remember_retries() -> Result<()> {
    let mut c = Cluster::new("restart", 3).await?;
    c.write(1, "k", 1, "one").await?;
    // All at once, within their leases. Routing never notices.
    let version = c.route().version;
    for node in 1..=3 {
        c.kill(node);
    }
    for node in 1..=3 {
        c.start(node).await?;
    }
    c.settle().await;
    assert_eq!(c.route().version, version);
    c.check("k", Some("one")).await;
    assert_eq!(c.write(1, "k", 1, "one").await?, 1);

    // One after the other, handing over without any time passing.
    let mut sequence = 1;
    for node in [1, 2, 3] {
        c.servers.remove(&node).unwrap().shutdown().await?;
        assert!(!c.serving().contains(&node));
        c.settle().await;
        sequence += 1;
        let head = c.serving()[0];
        let data = format!("v{sequence:02}");
        let version = c.write(head, "k", sequence, &data).await?;
        assert_eq!(u64::from(version), sequence);
        c.start(node).await?;
        c.settle().await;
        assert_eq!(c.serving().len(), 3);
        c.check("k", Some(&data)).await;
    }

    // Only the last serving replica may bring a stopped chain back.
    for node in c.serving() {
        c.servers.remove(&node).unwrap().shutdown().await?;
    }
    let last = c.route().members[0].node.get();
    for node in (1..=3).filter(|node| *node != last) {
        c.start(node).await?;
    }
    for _ in 0..5 {
        let _ = c.round().await;
    }
    assert!(c.serving().is_empty());
    c.start(last).await?;
    c.settle().await;
    assert_eq!(c.serving().len(), 3);
    c.check("k", Some("v04")).await;
    assert_eq!(c.write(last, "k", 4, "v04").await?, 4);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn swapped_replaced_and_rolled_back_disks_are_refused() -> Result<()> {
    let mut c = Cluster::new("disks", 3).await?;
    c.write(1, "k", 1, "one").await?;
    let saved = c.root.join("saved");
    c.servers.remove(&3).unwrap().shutdown().await?;
    copy_dir(&c.path(3), &saved);
    c.settle().await;
    c.write(1, "k", 2, "two").await?;
    c.start(3).await?;
    c.settle().await;
    c.check("k", Some("two")).await;

    // Swapped directories fail before anything registers.
    let spare = c.root.join("spare");
    c.kill(2);
    c.kill(3);
    fs::rename(c.path(2), &spare)?;
    fs::rename(c.path(3), c.path(2))?;
    fs::rename(&spare, c.path(3))?;
    for node in [2, 3] {
        assert_eq!(code(c.start(node).await), StatusCode::VersionMismatch);
    }
    fs::rename(c.path(2), &spare)?;
    fs::rename(c.path(3), c.path(2))?;
    fs::rename(&spare, c.path(3))?;
    c.start(2).await?;
    let _ = c.round().await;

    // Still within the lease of node 3, which routing shows as serving.
    let current = c.root.join("current");
    copy_dir(&c.path(3), &current);
    copy_dir(&saved, &c.path(3));
    assert_eq!(code(c.start(3).await), StatusCode::VersionMismatch);
    fs::remove_dir_all(c.path(3))?;
    assert_eq!(code(c.start(3).await), StatusCode::VersionMismatch);
    format_target(&c.path(3), CLUSTER, TargetId(3), LAYOUT)?;
    assert_eq!(code(c.start(3).await), StatusCode::VersionMismatch);

    // Once the chain continues without it, either disk may catch up.
    c.expire().await;
    c.settle().await;
    assert_eq!(c.serving(), [1, 2]);
    for replacement in [false, true] {
        if !replacement {
            copy_dir(&saved, &c.path(3));
        }
        c.start(3).await?;
        c.settle().await;
        assert_eq!(c.serving(), [1, 2, 3]);
        c.check("k", Some("two")).await;
        if !replacement {
            c.servers.remove(&3).unwrap().shutdown().await?;
            fs::remove_dir_all(c.path(3))?;
            format_target(&c.path(3), CLUSTER, TargetId(3), LAYOUT)?;
            c.settle().await;
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_returning_disk_catches_up_while_writes_continue() -> Result<()> {
    const KEYS: u64 = 300; // more than one page
    let mut c = Cluster::new("catchup", 3).await?;
    for key in 0..KEYS {
        c.write(1, &format!("k{key:03}"), 1, "a00001").await?;
    }
    c.kill(3);
    c.expire().await;
    c.settle().await;
    for key in (0..KEYS).step_by(3) {
        c.write(1, &format!("k{key:03}"), 2, "a00002").await?;
    }
    // A blank disk has to receive everything.
    fs::remove_dir_all(c.path(3))?;
    format_target(&c.path(3), CLUSTER, TargetId(3), LAYOUT)?;
    c.start(3).await?;

    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut writers = tokio::task::JoinSet::new();
    for lane in 0..4 {
        let (manager, stop) = (Arc::clone(&c.manager), Arc::clone(&stop));
        writers.spawn(async move {
            let mut expected = std::collections::BTreeMap::new();
            let mut key = lane;
            let mut during = 0;
            while !stop.load(std::sync::atomic::Ordering::SeqCst) {
                // Revisit keys on both sides of the cursor and add new ones.
                key = (key + 28) % (KEYS + 60);
                let name = format!("k{key:03}");
                let first = match key {
                    KEYS.. => 1,
                    _ if key % 3 == 0 => 3,
                    _ => 2,
                };
                let sequence = expected.get(&key).map_or(first, |last| last + 1);
                let data = format!("b{sequence:05}");
                loop {
                    let route = manager.current().chains[&CHAIN].clone();
                    let at = ChainEpoch {
                        chain: CHAIN,
                        version: route.version,
                    };
                    let head = route.serving().next().unwrap().client;
                    if let Ok(version) = write(head, at, &name, sequence, &data).await {
                        assert_eq!(u64::from(version), sequence);
                        during += u32::from(route.syncing().is_some());
                        break;
                    }
                    tokio::task::yield_now().await;
                }
                expected.insert(key, sequence);
            }
            (expected, during)
        });
    }
    c.settle().await;
    assert_eq!(c.serving(), [1, 2, 3]);
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    let mut expected = std::collections::BTreeMap::new();
    let mut during = 0;
    while let Some(result) = writers.join_next().await {
        let (keys, count) = result.unwrap();
        expected.extend(keys);
        during += count;
    }
    assert!(during > 0, "no write completed during the catch-up");
    c.settle().await;
    for key in 0..KEYS + 60 {
        let last = match expected.get(&key) {
            Some(sequence) => Some(format!("b{sequence:05}")),
            None if key >= KEYS => None,
            None if key % 3 == 0 => Some("a00002".into()),
            None => Some("a00001".into()),
        };
        c.check(&format!("k{key:03}"), last.as_deref()).await;
    }
    Ok(())
}

/// Reordering keeps all members but changes who decides about staged writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_new_head_drops_what_it_never_saw_and_finishes_what_it_did() -> Result<()> {
    for (broken, expected) in [(2, "old"), (3, "new")] {
        let mut c = Cluster::new(&format!("reorder{broken}"), 3).await?;
        c.write(1, "k", 1, "old").await?;
        c.kill(broken);
        assert!(c.write(1, "k", 2, "new").await.is_err());
        c.start(broken).await?;
        c.manager.apply(Command::Rotate(CHAIN))?;
        c.settle().await;
        assert_eq!(c.serving(), [2, 3, 1]);
        c.check("k", Some(expected)).await;
        assert_eq!(c.write(2, "k", 2, "new").await?, 2);
        c.check("k", Some("new")).await;
        assert_eq!(c.write(2, "k", 3, "end").await?, 3);
        c.check("k", Some("end")).await;
    }
    Ok(())
}

/// A write that readers may have seen at the lost tail stays invisible *and*
/// unread at the replica that now feeds the returning one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn catching_up_waits_for_writes_from_before_the_failure() -> Result<()> {
    let mut c = Cluster::new("inherited", 3).await?;
    c.write(1, "k", 1, "old").await?;
    c.kill(3);
    assert!(c.write(1, "k", 2, "new").await.is_err());
    c.expire().await;
    c.start(3).await?;
    // Let node 3 return before the others have handled its absence.
    c.servers[&3].heartbeat().await?;
    let _ = c.servers[&3].advance().await;
    assert!(c.route().syncing().is_some());
    for node in [2, 1, 3, 2] {
        c.servers[&node].heartbeat().await?;
        let _ = c.servers[&node].advance().await;
        let value = c.read(2, "k").await;
        assert_ne!(value, Ok(Some("old".into())), "after node {node}");
    }
    c.settle().await;
    assert_eq!(c.serving(), [1, 2, 3]);
    c.check("k", Some("new")).await;
    Ok(())
}

/// The background tasks alone keep a cluster going, in real time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn servers_run_unattended() -> Result<()> {
    use threefs_mgmtd::SteadyClock;
    let root = scratch("background");
    let manager = Arc::new(Manager::new(SteadyClock::default(), 600_000));
    let mut servers = Vec::new();
    for node in 1..=3 {
        format_target(
            &root.join(node.to_string()),
            CLUSTER,
            TargetId(node.into()),
            LAYOUT,
        )?;
        let clock = Arc::new(SteadyClock::default());
        let config = config(&root, node, true);
        servers.push(StorageServer::start(config, Arc::clone(&manager), clock).await?);
    }
    manager.apply(Command::SetChain {
        id: CHAIN,
        targets: (1..=3).map(TargetId).collect(),
    })?;
    let put = async |sequence: u64| {
        let attempt = async {
            loop {
                manager.expire();
                let route = manager.current().chains[&CHAIN].clone();
                let at = ChainEpoch {
                    chain: CHAIN,
                    version: route.version,
                };
                let head = route.serving().next().map(|m| m.client);
                if let Some(head) = head
                    && let Ok(version) = write(head, at, "k", sequence, "value").await
                {
                    assert_eq!(u64::from(version), sequence);
                    return route;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(60), attempt)
            .await
            .expect("no progress")
    };
    put(1).await;
    drop(servers.remove(0));
    let route = put(2).await;
    assert_eq!(route.serving().count(), 2);
    let clock = Arc::new(SteadyClock::default());
    loop {
        match StorageServer::start(config(&root, 1, true), Arc::clone(&manager), clock.clone())
            .await
        {
            Ok(server) => servers.push(server),
            Err(_) => {
                tokio::time::sleep(Duration::from_millis(5)).await;
                continue;
            }
        }
        break;
    }
    let mut sequence = 2;
    while put(sequence + 1).await.serving().count() < 3 {
        sequence += 1;
        assert!(sequence < 5000);
    }
    for server in &servers {
        let status = &server.status()[0];
        assert!(status.epoch.is_some(), "{status:?}");
    }
    for server in servers {
        server.shutdown().await?;
    }
    fs::remove_dir_all(root)?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lost_disk_leaves_its_chain_while_the_node_keeps_its_lease() -> Result<()> {
    let mut c = Cluster::new("disk", 3).await?;
    c.write(1, "k", 1, "one").await?;
    // Any role, without letting a lease run out.
    for (sequence, lost) in [(2, 1), (3, 3), (4, 2)] {
        let id = TargetId(lost.into());
        c.servers[&lost].fail_target(id, "for the test").await?;
        assert!(!c.serving().contains(&lost));
        let status = c.servers[&lost].status().remove(0);
        assert!(!status.reads && !status.writes && status.epoch.is_none());
        let refused = c.read(lost, "k").await;
        assert_eq!(code(refused), StatusCode::NotAdmitted);
        // It keeps its lease but never offers the disk again.
        for _ in 0..5 {
            for (node, server) in &c.servers {
                server.heartbeat().await?;
                server.check_disks().await?;
                let step = server.advance().await;
                assert!(step.is_err() || *node != lost);
            }
        }
        let head = c.serving()[0];
        let data = ["one", "two", "six", "ten"][sequence as usize - 1];
        eventually_written(&c, head, sequence, data).await;
        assert_eq!(c.serving().len(), 2);
        c.check("k", Some(data)).await;

        c.kill(lost);
        c.start(lost).await?;
        c.settle().await;
        assert_eq!(c.serving().len(), 3);
        c.check("k", Some(data)).await;
    }
    let unknown = c.servers[&1].fail_target(TargetId(9), "none").await;
    assert_eq!(code(unknown), StatusCode::NotFound);

    // The last replica may only return itself.
    for node in [1, 2, 3] {
        c.servers[&node]
            .fail_target(TargetId(node.into()), "all")
            .await?;
    }
    assert!(c.serving().is_empty());
    for node in [1, 2, 3] {
        c.kill(node);
        c.start(node).await?;
    }
    c.settle().await;
    c.check("k", Some("ten")).await;
    Ok(())
}

async fn eventually_written(c: &Cluster, head: u32, sequence: u64, data: &str) {
    for _ in 0..100 {
        if c.write(head, "k", sequence, data).await.is_ok() {
            return;
        }
        for server in c.servers.values() {
            let _ = server.heartbeat().await;
            let _ = server.advance().await;
        }
    }
    panic!("the chain did not continue without the lost disk");
}

/// Large values come straight from memory the second time, and look the same.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repeated_reads_of_large_values_return_the_same_bytes() -> Result<()> {
    let layout = threefs_chunk::EngineConfig {
        max_chunk: 1 << 20,
        regions: 17,
    };
    let c = Cluster::with_layout("large", 3, layout).await?;
    for (sequence, len) in (1..).zip([8191, 8192, 70_000, 600_000]) {
        let value: Bytes = (0..len).map(|i: u32| (i * 31 % 253) as u8).collect();
        let chunk = ChunkId::new(len.to_be_bytes());
        let request = WriteChunk {
            at: c.at(),
            chunk: chunk.clone(),
            tag: tag(1, sequence),
            flags: 0,
            offset: 0,
            data: value.clone(),
        };
        let version = call(c.servers[&1].addresses().0, &request).await?.version;
        for (offset, size) in [
            (0, len),
            (0, 1 << 20),
            (5, len / 2),
            (len - 9, 20),
            (len, 1),
        ] {
            let end = len.min(offset + size);
            let expected = value.slice(offset as usize..end as usize);
            let ranges = vec![ChunkRange {
                chunk: chunk.clone(),
                offset,
                len: size.min(threefs_storage::MAX_VALUE as u32),
            }];
            for round in 0..9 {
                let server = c.servers[&(round % 3 + 1)].addresses().0;
                let request = ReadChunks {
                    at: c.at(),
                    ranges: ranges.clone(),
                };
                let read = call(server, &request).await?;
                assert!(read.values == [Some(expected.clone())]);
                let request = ReadVersions {
                    at: c.at(),
                    flags: 0,
                    ranges: ranges.clone(),
                };
                let content = ChunkContent::Data(expected.clone());
                let read = call(server, &request).await?;
                assert!(read.values == [ChunkVersion { version, content }]);
            }
        }
    }
    Ok(())
}

/// Each replica reports the client reads that it served itself, and keeps
/// that knowledge when the chain changes around it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replicas_remember_client_reads_across_chain_versions() -> Result<()> {
    let micros = || {
        let time = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
        time.unwrap().as_micros() as u64
    };
    let before = micros();
    let mut c = Cluster::new("accesses", 3).await?;
    let started = micros();
    for (sequence, key) in ["a", "b", "c"].into_iter().enumerate() {
        c.write(1, key, sequence as u64 + 1, "data").await?;
    }
    let read = async |c: &Cluster, node: u32, flags, keys: &[&str]| {
        let range = |key: &&str| ChunkRange {
            chunk: ChunkId::new(*key),
            offset: 0,
            len: 4,
        };
        let request = ReadVersions {
            at: c.at(),
            flags,
            ranges: keys.iter().map(range).collect(),
        };
        call(c.servers[&node].addresses().0, &request).await
    };
    let accesses = async |c: &Cluster, node: u32| {
        let request = ListAccesses {
            at: c.at(),
            chunks: ["a", "b", "c", "absent"].map(ChunkId::new).into(),
        };
        let listed = call(c.servers[&node].addresses().0, &request).await;
        listed.map(|listed| listed.accesses)
    };
    let counts = |list: &[ChunkAccess]| list.iter().map(|a| a.count).collect::<Vec<_>>();

    let from = micros();
    read(&c, 2, 0, &["a", "absent", "b"]).await?;
    read(&c, 2, 0, &["a"]).await?;
    read(&c, 2, ReadVersions::BACKGROUND, &["b", "c"]).await?;
    let until = micros();
    let seen = accesses(&c, 2).await?;
    assert_eq!(counts(&seen), [2, 1, 0, 0]);
    for access in &seen[..2] {
        assert!((from..=until).contains(&access.last));
    }
    for access in &seen[2..] {
        assert!((before..=started).contains(&access.last));
    }
    assert_eq!(counts(&accesses(&c, 1).await?), [0; 4]);

    let old = c.at();
    c.kill(3);
    assert_eq!(c.expire().await, [threefs_core::NodeId(3)]);
    c.settle().await;
    assert_ne!(c.at(), old);
    assert_eq!(c.serving(), [1, 2]);
    assert_eq!(accesses(&c, 2).await?, seen);

    let request = ListAccesses {
        at: old,
        chunks: vec![ChunkId::new("a")],
    };
    let refused = call(c.servers[&2].addresses().0, &request).await;
    assert_eq!(code(refused), StatusCode::VersionMismatch);
    let request = ListAccesses {
        at: c.at(),
        chunks: vec![ChunkId::new("a"); 257],
    };
    let refused = call(c.servers[&2].addresses().0, &request).await;
    assert_eq!(code(refused), StatusCode::InvalidArgument);

    // After a restart it knows nothing, and says since when.
    c.kill(2);
    let restart = micros();
    c.start(2).await?;
    c.settle().await;
    let seen = accesses(&c, 2).await?;
    assert_eq!(counts(&seen), [0; 4]);
    assert!(seen.iter().all(|access| access.last >= restart));
    Ok(())
}
