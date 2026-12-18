//! Exercise the fixed chain through real sockets and WAL-backed replicas.
//! Restarts here are clean. The chunk engine separately tests abrupt death.

use std::fs::{self, File};
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::Arc;

use bytes::Bytes;
use threefs_chunk::{CHUNKS_PER_GROUP, ChunkEngine, EngineConfig};
use threefs_core::{
    ChainId, ChainVersion, ChannelId, ChannelSeqNum, ChunkId, ChunkVer, ClientId, FeatureFlags,
    NodeId, Result, StatusCode,
};
use threefs_net::{TcpMesh, TcpServer};
use threefs_storage::{Chain, Mutation, Replica, RequestId};

const HEAD: NodeId = NodeId(1);
const MIDDLE: NodeId = NodeId(2);
const TAIL: NodeId = NodeId(3);
const PEERS: [NodeId; 3] = [HEAD, MIDDLE, TAIL];
const CHAIN: ChainId = ChainId(18);
const EPOCH: ChainVersion = ChainVersion(5);
const CONFIG: EngineConfig = EngineConfig {
    slot_size: 1 << 20,
    groups: 1,
};

struct Disks(PathBuf);

impl Disks {
    fn new(name: &str) -> Result<Self> {
        let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("chain-{name}-{}", std::process::id()));
        fs::create_dir(&path)?;
        Ok(Self(path))
    }

    fn path(&self, node: NodeId) -> PathBuf {
        self.0.join(node.get().to_string())
    }

    fn open(&self, node: NodeId) -> Result<ChunkEngine> {
        ChunkEngine::open_with_config(&self.path(node), CONFIG)
    }

    // Runtime shutdown drains blocking work and drops connection tasks before
    // another session attempts to acquire the same exclusive file locks.
    fn run(&self, work: impl AsyncFnOnce(Chain<TcpMesh>) -> Result<()>) -> Result<()> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        runtime.block_on(async {
            let mut servers = Vec::new();
            for node in PEERS {
                let engine = Arc::new(self.open(node)?);
                let replica = Arc::new(Replica::new(engine, CHAIN, EPOCH, node == TAIL));
                let server = TcpServer::bind(([127, 0, 0, 1], 0).into(), move |packet| {
                    let replica = replica.clone();
                    async move {
                        tokio::task::spawn_blocking(move || replica.handle(packet))
                            .await
                            .expect("replica task failed")
                    }
                })
                .await?;
                servers.push(server);
            }
            let addresses = PEERS
                .into_iter()
                .zip(servers.iter().map(TcpServer::local_addr));
            let mesh = TcpMesh::connect(NodeId(4), addresses).await?;
            work(Chain::new(CHAIN, EPOCH, PEERS.to_vec(), mesh)?).await
        })
    }
}

impl Drop for Disks {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn request(sequence: u64) -> RequestId {
    RequestId {
        client: ClientId(0x1234_5678_90ab_cdef_0123_4567_89ab_cdef),
        channel: ChannelId(7),
        sequence: ChannelSeqNum(sequence),
    }
}

async fn update(chain: &Chain<TcpMesh>, id: &ChunkId, seq: u64, op: Mutation) -> Result<ChunkVer> {
    chain
        .update(id, request(seq), op, FeatureFlags::DEFAULT)
        .await
}

async fn check_reads(chain: &Chain<TcpMesh>, id: &ChunkId, expected: Option<&[u8]>) -> Result<()> {
    for node in PEERS {
        assert_eq!(chain.read(node, id).await?.as_deref(), expected, "{node}");
    }
    Ok(())
}

#[test]
fn retries_after_restart_preserve_versions_and_tombstones() -> Result<()> {
    let disks = Disks::new("retry")?;
    let id = ChunkId::new(b"large\0key");
    let data = Bytes::from([0_u8, 1, 2, 255].repeat(32768));
    let write = Mutation::Write {
        offset: 2,
        data: data.clone(),
    };
    let mut expected = vec![0, 0];
    expected.extend_from_slice(&data);
    disks.run(async |chain| {
        assert_eq!(update(&chain, &id, 1, write.clone()).await?, ChunkVer(1));
        check_reads(&chain, &id, Some(&expected)).await?;
        assert_eq!(chain.verify().await?, 1);
        Ok(())
    })?;
    disks.run(async |chain| {
        assert_eq!(update(&chain, &id, 1, write).await?, ChunkVer(1));
        let conflict = update(&chain, &id, 1, Mutation::Remove).await.unwrap_err();
        assert_eq!(conflict.code(), StatusCode::VersionMismatch);
        check_reads(&chain, &id, Some(&expected)).await?;
        assert_eq!(
            update(&chain, &id, 2, Mutation::Truncate(5)).await?,
            ChunkVer(2)
        );
        assert_eq!(
            update(&chain, &id, 3, Mutation::Extend(7)).await?,
            ChunkVer(3)
        );
        check_reads(&chain, &id, Some(&[0, 0, 0, 1, 2, 0, 0])).await?;
        assert_eq!(update(&chain, &id, 4, Mutation::Remove).await?, ChunkVer(4));
        Ok(())
    })?;
    disks.run(async |chain| {
        assert_eq!(update(&chain, &id, 4, Mutation::Remove).await?, ChunkVer(4));
        check_reads(&chain, &id, None).await?;
        assert_eq!(chain.verify().await?, 1);
        Ok(())
    })
}

#[test]
fn resync_restores_a_missing_value_and_replaces_stale_data_with_a_tombstone() -> Result<()> {
    let disks = Disks::new("resync")?;
    let live = ChunkId::new(b"live");
    let deleted = ChunkId::new(b"deleted");
    let write = Mutation::Write {
        offset: 0,
        data: Bytes::from_static(b"hello"),
    };
    disks.run(async |chain| {
        update(&chain, &live, 1, write.clone()).await?;
        update(&chain, &deleted, 2, write).await?;
        Ok(())
    })?;
    let old = disks.open(MIDDLE)?.get(&deleted)?.read()?;
    disks.run(async |chain| {
        update(&chain, &deleted, 3, Mutation::Remove).await?;
        assert_eq!(chain.verify().await?, 2);
        Ok(())
    })?;
    {
        let middle = disks.open(MIDDLE)?;
        middle.remove(&live)?;
        middle.remove(&deleted)?;
        middle.put(deleted.clone(), ChunkVer(1), &old)?;
    }
    disks.run(async |chain| {
        assert_eq!(
            chain.verify().await.unwrap_err().code(),
            StatusCode::ChecksumMismatch
        );
        assert_eq!(
            chain.resync(TAIL).await.unwrap_err().code(),
            StatusCode::InvalidArgument
        );
        assert_eq!(chain.resync(MIDDLE).await?, 2);
        assert_eq!(chain.resync(MIDDLE).await?, 0);
        check_reads(&chain, &live, Some(b"hello")).await?;
        check_reads(&chain, &deleted, None).await?;
        assert_eq!(chain.verify().await?, 2);
        Ok(())
    })
}

#[test]
fn corrupt_middle_extent_fails_reads_verify_and_resync() -> Result<()> {
    let disks = Disks::new("bitflip")?;
    let id = ChunkId::new(b"damaged");
    let data = Bytes::from_static(b"check the last byte");
    let write = Mutation::Write {
        offset: 0,
        data: data.clone(),
    };
    disks.run(async |chain| {
        update(&chain, &id, 1, write.clone()).await?;
        assert_eq!(chain.verify().await?, 1);
        Ok(())
    })?;
    // Change only the final payload byte. Leave the WAL and stored CRC intact.
    let meta = disks.open(MIDDLE)?.get(&id)?.meta().clone();
    let slot =
        u64::from(meta.position.group) * CHUNKS_PER_GROUP as u64 + u64::from(meta.position.slot);
    let offset = slot * u64::from(CONFIG.slot_size) + u64::from(meta.len) - 1;
    let file = File::options()
        .read(true)
        .write(true)
        .open(disks.path(MIDDLE).join("extents.bin"))?;
    let mut byte = [0];
    file.read_exact_at(&mut byte, offset)?;
    byte[0] ^= 1;
    file.write_all_at(&byte, offset)?;
    file.sync_all()?;
    drop(file);
    disks.run(async |chain| {
        for err in [
            chain.read(MIDDLE, &id).await.unwrap_err(),
            chain.verify().await.unwrap_err(),
            chain.resync(MIDDLE).await.unwrap_err(),
            chain.read(MIDDLE, &id).await.unwrap_err(),
        ] {
            assert_eq!(err.code(), StatusCode::ChecksumMismatch);
        }
        for node in [HEAD, TAIL] {
            assert_eq!(chain.read(node, &id).await?.as_ref(), Some(&data));
        }
        Ok(())
    })?;
    // Only an explicit offline removal makes this a missing-key repair.
    disks.open(MIDDLE)?.remove(&id)?;
    disks.run(async |chain| {
        assert_eq!(chain.resync(MIDDLE).await?, 1);
        assert_eq!(chain.verify().await?, 1);
        assert_eq!(update(&chain, &id, 1, write).await?, ChunkVer(1));
        check_reads(&chain, &id, Some(&data)).await?;
        Ok(())
    })
}
