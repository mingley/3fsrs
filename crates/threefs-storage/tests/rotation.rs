//! Exercise local reconfiguration through its public API and real TCP pairs.
//! Reopening in a fresh runtime makes every session use only persisted state.

use std::fs;
use std::path::{Path, PathBuf};

use threefs_chunk::{ChunkEngine, EngineConfig};
use threefs_core::{
    ChainVersion, ChannelId, ChannelSeqNum, ChunkId, ChunkVer, ClientId, FeatureFlags, NodeId,
    Result, StatusCode,
};
use threefs_storage::{LocalChain, Mutation, RequestId};

struct Cluster(PathBuf);

fn run<T>(task: impl Future<Output = Result<T>>) -> Result<T> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(task)
}

impl Cluster {
    fn new(name: &str) -> Result<Self> {
        let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("rotate-{name}-{}", std::process::id()));
        fs::create_dir(&dir)?;
        Ok(Self(dir))
    }

    fn root(&self) -> PathBuf {
        self.0.join("chain")
    }

    fn session<T>(&self, f: impl AsyncFnOnce(LocalChain) -> Result<T>) -> Result<T> {
        run(async { f(LocalChain::open(&self.root()).await?).await })
    }

    fn refuses_open(&self, code: StatusCode) {
        assert_eq!(self.session(async |_| Ok(())).unwrap_err().code(), code);
    }

    fn disk(&self, node: u32) -> Result<ChunkEngine> {
        ChunkEngine::open_with_config(
            &self.root().join(node.to_string()),
            EngineConfig {
                max_chunk: 1 << 20,
                regions: 256,
            },
        )
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn write(offset: u32, data: &'static [u8]) -> Mutation {
    Mutation::Write {
        offset,
        data: data.into(),
    }
}

async fn update(
    local: &LocalChain,
    key: &ChunkId,
    channel: u16,
    seq: u64,
    op: Mutation,
) -> Result<ChunkVer> {
    let request = RequestId {
        client: ClientId(7),
        channel: ChannelId(channel),
        sequence: ChannelSeqNum(seq),
    };
    local
        .chain()
        .update(key, request, op, FeatureFlags::DEFAULT)
        .await
}

async fn check(local: &LocalChain, key: &ChunkId, expected: Option<&[u8]>) -> Result<()> {
    for peer in local.route().peers {
        assert_eq!(local.chain().read(peer, key).await?.as_deref(), expected);
    }
    assert_eq!(local.chain().verify().await?, 1);
    Ok(())
}

#[test]
fn writes_and_durable_receipts_follow_the_epoch_even_when_order_repeats() -> Result<()> {
    let disks = Cluster::new("receipts")?;
    let key = ChunkId::new(b"model\0v1");
    let initial = [NodeId(1), NodeId(2), NodeId(3)];
    let versions = disks.session(async |mut local| {
        assert_eq!(local.route().epoch, ChainVersion(1));
        assert_eq!(local.route().peers, initial);
        // Both serializations produce the same bytes. The version returned
        // to each writer must survive even if it was the first of the two.
        let (a, b) = tokio::try_join!(
            update(&local, &key, 1, 1, write(0, b"abc")),
            update(&local, &key, 2, 1, write(3, b"def")),
        )?;
        assert_eq!([a.min(b), a.max(b)], [ChunkVer(1), ChunkVer(2)]);
        check(&local, &key, Some(b"abcdef")).await?;
        let next = local.rotate(ChainVersion(1)).await?;
        assert_eq!(next.epoch, ChainVersion(2));
        assert_eq!(next.peers, [NodeId(2), NodeId(3), NodeId(1)]);
        assert_eq!(local.route(), next);
        check(&local, &key, Some(b"abcdef")).await?;
        assert_eq!(
            update(&local, &key, 3, 1, Mutation::Truncate(4)).await?,
            ChunkVer(3)
        );
        Ok((a, b))
    })?;

    disks.session(async |mut local| {
        assert_eq!(local.route().epoch, ChainVersion(2));
        assert_eq!(local.route().peers, [NodeId(2), NodeId(3), NodeId(1)]);
        assert_eq!(
            update(&local, &key, 1, 1, write(0, b"abc")).await?,
            versions.0
        );
        assert_eq!(
            update(&local, &key, 2, 1, write(3, b"def")).await?,
            versions.1
        );
        check(&local, &key, Some(b"abcd")).await?;

        let third = local.rotate(ChainVersion(2)).await?;
        assert_eq!(third.epoch, ChainVersion(3));
        assert_eq!(third.peers, [NodeId(3), NodeId(1), NodeId(2)]);
        assert_eq!(
            update(&local, &key, 3, 2, Mutation::Remove).await?,
            ChunkVer(4)
        );
        let fourth = local.rotate(ChainVersion(3)).await?;
        assert_eq!(fourth.epoch, ChainVersion(4));
        assert_eq!(fourth.peers, initial);
        // Returning to the same order must never make epoch one current.
        let err = local.rotate(ChainVersion(1)).await.unwrap_err();
        assert_eq!(err.code(), StatusCode::VersionMismatch);
        assert_eq!(local.route(), fourth);
        check(&local, &key, None).await
    })?;

    disks.session(async |local| {
        assert_eq!(local.route().epoch, ChainVersion(4));
        assert_eq!(local.route().peers, initial);
        assert_eq!(
            update(&local, &key, 3, 2, Mutation::Remove).await?,
            ChunkVer(4)
        );
        assert_eq!(
            update(&local, &key, 2, 1, write(3, b"def")).await?,
            versions.1
        );
        check(&local, &key, None).await?;
        assert_eq!(
            update(&local, &key, 1, 2, write(0, b"new")).await?,
            ChunkVer(5)
        );
        check(&local, &key, Some(b"new")).await
    })
}

#[test]
fn repair_uses_the_current_tail_and_fences_the_replaced_disk() -> Result<()> {
    let disks = Cluster::new("repair")?;
    let root = disks.root();
    let key = ChunkId::new(b"payload");
    disks.session(async |mut local| {
        update(&local, &key, 1, 1, write(0, b"value")).await?;
        local.rotate(ChainVersion(1)).await?;
        Ok(())
    })?;

    let current_tail = root.join("1");
    let removed = disks.0.join("removed");
    fs::rename(&current_tail, &removed)?;
    disks.refuses_open(StatusCode::Unavailable);
    let err = run(LocalChain::resync(&root, NodeId(1))).unwrap_err();
    assert_eq!(err.code(), StatusCode::InvalidArgument);
    assert!(!current_tail.try_exists()?);
    fs::rename(&removed, &current_tail)?;

    // Node 3 is now the middle. Losing it must be repairable from node 1.
    let old_tail = root.join("3");
    fs::rename(&old_tail, &removed)?;
    disks.refuses_open(StatusCode::Unavailable);
    assert_eq!(run(LocalChain::resync(&root, NodeId(3)))?, 1);
    assert_eq!(run(LocalChain::resync(&root, NodeId(3)))?, 0);
    disks.session(async |local| {
        assert_eq!(local.route().peers, [NodeId(2), NodeId(3), NodeId(1)]);
        check(&local, &key, Some(b"value")).await
    })?;

    // Even with identical bytes, the retired disk cannot rejoin just by
    // reappearing at its old path.
    fs::rename(&old_tail, disks.0.join("replacement"))?;
    fs::rename(&removed, &old_tail)?;
    disks.refuses_open(StatusCode::VersionMismatch);
    Ok(())
}

#[test]
fn same_epoch_wrong_node_or_cluster_is_rejected() -> Result<()> {
    let a = Cluster::new("identity-a")?;
    let b = Cluster::new("identity-b")?;
    for disks in [&a, &b] {
        disks.session(async |mut local| {
            local.rotate(ChainVersion(1)).await?;
            Ok(())
        })?;
    }

    let original = a.root().join("2");
    let parked = a.0.join("parked");
    let swap = |other: &Path| -> Result<()> {
        fs::rename(&original, &parked)?;
        fs::rename(other, &original)?;
        fs::rename(&parked, other)?;
        Ok(())
    };
    for other in [a.root().join("3"), b.root().join("2")] {
        swap(&other)?;
        a.refuses_open(StatusCode::VersionMismatch);
        swap(&other)?;
    }
    for disks in [&a, &b] {
        disks.session(async |local| {
            assert_eq!(local.route().epoch, ChainVersion(2));
            assert_eq!(local.chain().verify().await?, 0);
            Ok(())
        })?;
    }
    Ok(())
}

#[test]
fn a_matching_node_and_role_cannot_hide_a_rolled_back_epoch() -> Result<()> {
    let disks = Cluster::new("rollback")?;
    let tail = disks.root().join("3");
    let snapshot = disks.0.join("snapshot");
    let key = ChunkId::new(b"snapshot");
    disks.session(async |local| {
        update(&local, &key, 1, 1, write(0, b"old")).await?;
        Ok(())
    })?;
    fs::create_dir(&snapshot)?;
    for entry in fs::read_dir(&tail)? {
        let entry = entry?;
        fs::copy(entry.path(), snapshot.join(entry.file_name()))?;
    }
    disks.session(async |mut local| {
        for epoch in 1..=3 {
            local.rotate(ChainVersion(epoch)).await?;
        }
        assert_eq!(local.route().epoch, ChainVersion(4));
        assert_eq!(local.route().peers[2], NodeId(3));
        update(&local, &key, 1, 2, write(0, b"new")).await?;
        check(&local, &key, Some(b"new")).await
    })?;
    fs::rename(&tail, disks.0.join("current"))?;
    fs::rename(&snapshot, &tail)?;
    disks.refuses_open(StatusCode::VersionMismatch);
    Ok(())
}

#[test]
fn recovery_follows_rotated_order_and_rotation_refuses_divergence() -> Result<()> {
    let disks = Cluster::new("recovery")?;
    let key = ChunkId::new(b"partial");
    disks.session(async |mut local| {
        local.rotate(ChainVersion(1)).await?;
        update(&local, &key, 1, 1, write(0, b"data")).await?;
        Ok(())
    })?;
    // Recreate the instant after tail publication, before either reverse
    // commit. The original tail is dirty and the original head is clean.
    for node in [2, 3] {
        let disk = disks.disk(node)?;
        let bytes = disk.get(&key)?.read()?;
        disk.remove(&key)?;
        disk.stage(key.clone(), ChunkVer(1), &bytes)?;
    }
    disks.session(async |local| {
        check(&local, &key, Some(b"data")).await?;
        assert_eq!(
            update(&local, &key, 1, 1, write(0, b"data")).await?,
            ChunkVer(1)
        );
        Ok(())
    })?;
    // Never promote an incomplete replica to tail. The old route must
    // still be authoritative on the next open.
    disks.disk(2)?.remove(&key)?;
    disks.session(async |mut local| {
        let err = local.rotate(ChainVersion(2)).await.unwrap_err();
        assert_eq!(err.code(), StatusCode::ChecksumMismatch);
        // A failed scrub follows retirement. Unlike an expected-epoch
        // mismatch, it must not leave the old handle able to serve traffic.
        let err = local.chain().read(NodeId(1), &key).await.unwrap_err();
        assert_eq!(err.code(), StatusCode::Unavailable);
        let err = update(&local, &key, 1, 2, Mutation::Remove)
            .await
            .unwrap_err();
        assert_eq!(err.code(), StatusCode::Unavailable);
        Ok(())
    })?;
    assert_eq!(run(LocalChain::resync(&disks.root(), NodeId(2)))?, 1);
    disks.session(async |local| {
        assert_eq!(local.route().epoch, ChainVersion(2));
        assert_eq!(local.route().peers, [NodeId(2), NodeId(3), NodeId(1)]);
        check(&local, &key, Some(b"data")).await
    })
}
