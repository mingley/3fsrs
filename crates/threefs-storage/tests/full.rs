//! Replicas that run out of space.
#![cfg(feature = "fault-injection")]

mod cluster;

use bytes::Bytes;
use cluster::*;
use threefs_chunk::EngineConfig;
use threefs_core::{ChunkId, Result, StatusCode, TargetId};
use threefs_proto::services::{ChunkChange, ChunkGuard, QueryChunk};
use threefs_storage::{WriteFault, format_target};

fn code<T: std::fmt::Debug>(result: Result<T>) -> StatusCode {
    result.unwrap_err().code()
}

/// Whether a write of this key is left unfinished on any server.
async fn is_pending(c: &Cluster, key: &str) -> bool {
    for server in c.servers.values() {
        let query = QueryChunk {
            chain: CHAIN,
            chunk: ChunkId::new(key),
        };
        match call(server.addresses().0, &query).await {
            Ok(state) if state.updated != state.committed => return true,
            Err(error) => assert_eq!(error.code(), StatusCode::NotFound),
            Ok(_) => {}
        }
    }
    false
}

async fn change(c: &Cluster, key: &str, sequence: u64, change: ChunkChange) -> Result<u32> {
    let head = c.servers[&c.serving()[0]].addresses().0;
    update(head, c.at(), key, sequence, ChunkGuard::Any, change).await
}

#[tokio::test]
async fn the_head_refuses_what_a_member_has_no_space_for() -> Result<()> {
    let mut c = Cluster::new("full", 2).await?;
    // The third one has 256 slots besides the engine's own reserve.
    let small = EngineConfig {
        max_chunk: 4096,
        regions: 2,
    };
    format_target(&c.path(3), CLUSTER, TargetId(3), small)?;
    c.start(3).await?;
    c.manager.apply(threefs_mgmtd::Command::SetChain {
        id: CHAIN,
        targets: [1, 2, 3].map(TargetId).to_vec(),
    })?;
    c.settle().await;
    assert_eq!(c.serving(), [1, 2, 3]);

    let value = "v".repeat(1000);
    let mut stored = 0;
    let refused = loop {
        match c.write(1, &format!("k{stored}"), 1, &value).await {
            Ok(_) => stored += 1,
            Err(error) => break error,
        }
        assert!(stored < 256);
    };
    assert_eq!(refused.code(), StatusCode::NoSpace);
    assert_eq!(stored, 256 - 4);
    let last = format!("k{stored}");
    assert!(!is_pending(&c, &last).await);
    c.check(&last, None).await;
    assert!(c.servers[&1].status()[0].full && !c.servers[&2].status()[0].full);

    // Asking the members changes nothing, neither does time.
    c.servers[&1].check_space().await?;
    assert_eq!(
        code(c.write(1, &last, 1, &value).await),
        StatusCode::NoSpace
    );

    // What fits into a slot of the same size is still possible.
    let other = "w".repeat(1000);
    for sequence in 2..40 {
        c.write(1, "k0", sequence, &other).await?;
    }
    c.check("k0", Some(&other)).await;
    let longer = ChunkChange::Put(Bytes::from("w".repeat(3900)));
    change(&c, "k0", 40, longer).await?;
    for i in 1..stored {
        change(&c, &format!("k{i}"), 2, ChunkChange::Remove).await?;
    }
    c.check("k1", None).await;
    Ok(())
}

#[tokio::test]
async fn a_write_refused_by_a_successor_finishes_once_there_is_space() -> Result<()> {
    let mut c = Cluster::new("refused", 3).await?;
    c.write(1, "a", 1, "old").await?;
    c.write(1, "b", 1, "old").await?;
    // The head has not heard of it.
    c.servers[&3].fail_writes(TargetId(3), Some(WriteFault::Full))?;
    assert_eq!(
        code(c.write(1, "a", 2, "new").await),
        StatusCode::Unavailable
    );
    assert!(is_pending(&c, "a").await);
    c.check("a", Some("old")).await;

    // A new head finds the same write. It leads without finishing it.
    c.kill(1);
    c.expire().await;
    for _ in 0..5 {
        let _ = c.round().await;
    }
    assert_eq!(c.serving(), [2, 3]);
    let status = c.servers[&2].status().remove(0);
    assert!(status.writes, "{status:?}");
    assert!(
        status
            .trouble
            .is_some_and(|e| e.code() == StatusCode::NoSpace)
    );
    c.check("b", Some("old")).await;

    c.servers[&3].fail_writes(TargetId(3), None)?;
    c.write(2, "b", 2, "new").await?;
    assert!(is_pending(&c, "a").await, "nobody has tried again yet");
    c.settle().await;
    assert!(!is_pending(&c, "a").await);
    c.check("a", Some("new")).await;
    c.check("b", Some("new")).await;
    Ok(())
}

#[tokio::test]
async fn a_full_replica_that_catches_up_leaves_the_chain() -> Result<()> {
    let mut c = Cluster::new("syncing", 3).await?;
    c.kill(3);
    c.expire().await;
    c.settle().await;
    for key in ["a", "b", "c"] {
        c.write(1, key, 1, "one").await?;
    }
    c.start(3).await?;
    c.servers[&3].fail_writes(TargetId(3), Some(WriteFault::Full))?;
    for _ in 0..10 {
        let _ = c.round().await;
        let _ = c.servers[&3].check_disks().await;
    }
    let trouble = c.servers[&3].status().remove(0).trouble.unwrap();
    assert!(trouble.message().contains("no space"), "{trouble}");
    assert_eq!(c.serving(), [1, 2]);
    assert!(c.route().syncing().is_none());
    c.write(1, "a", 2, "two").await?;
    c.check("a", Some("two")).await;
    Ok(())
}

/// Chunks of 60 KiB, and one member with room for 51 of them in three regions.
#[tokio::test]
async fn a_full_chain_can_be_emptied_and_filled_again() -> Result<()> {
    let clock = ManualClock::default();
    let mut c = Cluster {
        root: scratch("emptied"),
        manager: std::sync::Arc::new(Manager::new(clock.clone(), LEASE)),
        clock,
        servers: Default::default(),
    };
    for (node, regions) in [(1, 9), (2, 4), (3, 9)] {
        let layout = EngineConfig {
            max_chunk: 64 << 10,
            regions,
        };
        format_target(&c.path(node), CLUSTER, TargetId(node.into()), layout)?;
        c.start(node).await?;
    }
    c.manager.apply(threefs_mgmtd::Command::SetChain {
        id: CHAIN,
        targets: [1, 2, 3].map(TargetId).to_vec(),
    })?;
    c.settle().await;
    let value = "v".repeat(60_000);
    let mut removed = 0_usize;
    for round in 0..6 {
        let key = |n: usize| format!("{round}-{n}");
        // A tombstone stays for each removed chunk. All of them together fit
        // into one region or two. The space of five chunks is held back.
        let expected = 17 * (3 - removed.div_ceil(256)) - 5;
        let mut stored = 0;
        let mut patience = 1000;
        let refused = loop {
            match c.write(1, &key(stored), 1, &value).await {
                Ok(_) => stored += 1,
                // An idle disk makes room in the background.
                Err(_) if stored < expected && patience > 0 => {
                    patience -= 1;
                    c.servers[&2].check_disks().await?;
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
                Err(error) => break error,
            }
            c.servers[&1].check_space().await?;
        };
        assert_eq!(stored, expected, "round {round}");
        assert_eq!(refused.code(), StatusCode::NoSpace, "{refused}");
        assert!(!is_pending(&c, &key(stored)).await);
        c.check(&key(stored - 1), Some(&value[..2048])).await;
        // From here on the engine takes nothing but removals.
        c.servers[&2].fail_writes(TargetId(2), Some(WriteFault::Full))?;
        for n in 0..stored {
            change(&c, &key(n), 2, ChunkChange::Remove).await?;
        }
        c.check(&key(0), None).await;
        c.servers[&2].fail_writes(TargetId(2), None)?;
        c.servers[&1].check_space().await?;
        assert!(!c.servers[&1].status()[0].full);
        removed += stored;
    }
    Ok(())
}
