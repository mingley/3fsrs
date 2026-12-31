//! Many independent writers on one live chain, plus writers that share a key.
//! Each update must land exactly once and in one order on every replica.

use std::fs;
use std::path::PathBuf;
use std::sync::Arc;

use bytes::Bytes;
use threefs_core::{
    ChannelId, ChannelSeqNum, ChunkId, ChunkVer, ClientId, FeatureFlags, NodeId, Result,
};
use threefs_storage::{LocalChain, Mutation, RequestId};
use tokio::task::JoinSet;

const NODES: [NodeId; 3] = [NodeId(1), NodeId(2), NodeId(3)];
const WRITERS: u16 = 48;
const SHARED_WRITERS: u16 = 6;
const ROUNDS: u64 = 3;

struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn value(channel: u16, round: u64, len: usize) -> Bytes {
    vec![(u64::from(channel) * ROUNDS + round) as u8; len].into()
}

fn write(channel: u16, round: u64, len: usize) -> (RequestId, Mutation) {
    let request = RequestId {
        client: ClientId(3),
        channel: ChannelId(channel),
        sequence: ChannelSeqNum(round),
    };
    let data = value(channel, round, len);
    (request, Mutation::Write { offset: 0, data })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn distinct_and_shared_keys_survive_concurrent_writers_reads_and_reopen() -> Result<()> {
    let root = Scratch(
        PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("concurrent-{}", std::process::id())),
    );
    let local = Arc::new(LocalChain::open(&root.0).await?);
    let shared = ChunkId::new(b"shared");
    let own = |channel: u16| ChunkId::new(channel.to_be_bytes());
    // Straddle the limit on complete images retained by a write.
    let size = |channel: u16| {
        if channel.is_multiple_of(8) {
            150_000
        } else {
            900
        }
    };

    let mut tasks = JoinSet::new();
    for channel in 0..WRITERS {
        let local = local.clone();
        tasks.spawn(async move {
            let chain = local.chain();
            for round in 1..=ROUNDS {
                let (request, op) = write(channel, round, size(channel));
                for _ in 0..2 {
                    let version = chain
                        .update(&own(channel), request, op.clone(), FeatureFlags::DEFAULT)
                        .await?;
                    assert_eq!(version, ChunkVer(round as u32));
                }
                let node = NODES[usize::from(channel) % 3];
                assert_eq!(
                    chain.read(node, &own(channel)).await?,
                    Some(value(channel, round, size(channel)))
                );
            }
            Ok::<_, threefs_core::ThreeFsError>(Vec::new())
        });
    }
    for channel in 0..SHARED_WRITERS {
        let (local, shared) = (local.clone(), shared.clone());
        tasks.spawn(async move {
            let mut versions = Vec::new();
            for round in 1..=ROUNDS {
                let (request, op) = write(channel, round, 2000);
                let version = local
                    .chain()
                    .update(&shared, request, op, FeatureFlags::DEFAULT)
                    .await?;
                versions.push((version, value(channel, round, 2000)));
            }
            assert!(versions.is_sorted_by_key(|(version, _)| *version));
            Ok(versions)
        });
    }
    let mut history = Vec::new();
    while let Some(task) = tasks.join_next().await {
        history.extend(task.expect("writer panicked")?);
    }
    history.sort_unstable_by_key(|(version, _)| *version);
    let versions: Vec<_> = history.iter().map(|(version, _)| version.get()).collect();
    let total = u32::from(SHARED_WRITERS) * ROUNDS as u32;
    assert_eq!(versions, (1..=total).collect::<Vec<_>>());

    let local = Arc::into_inner(local).expect("writers finished");
    let check = async |local: &LocalChain| -> Result<()> {
        for node in NODES {
            for channel in 0..WRITERS {
                assert_eq!(
                    local.chain().read(node, &own(channel)).await?,
                    Some(value(channel, ROUNDS, size(channel)))
                );
            }
            let last = &history.last().unwrap().1;
            assert_eq!(
                local.chain().read(node, &shared).await?.as_ref(),
                Some(last)
            );
        }
        assert_eq!(local.chain().verify().await?, usize::from(WRITERS) + 1);
        Ok(())
    };
    check(&local).await?;
    drop(local);
    check(&LocalChain::open(&root.0).await?).await
}
