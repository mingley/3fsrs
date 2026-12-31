//! Repair a quarantined replica from the tail while the fixed chain is idle.
//! Reads from the replacement resume only after resync and verification.

use std::fs;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use threefs_chunk::{ChunkEngine, EngineConfig};
use threefs_core::{
    ChainId, ChainVersion, ChannelId, ChannelSeqNum, ChunkId, ChunkVer, ClientId, FeatureFlags,
    NodeId, Result, StatusCode, ThreeFsError,
};
use threefs_net::{SimNetwork, SimTransport};
use threefs_storage::{Chain, Mutation, Replica, RequestId};

const HEAD: NodeId = NodeId(1);
const MIDDLE: NodeId = NodeId(2);
const TAIL: NodeId = NodeId(3);
const CLIENT: NodeId = NodeId(4);
const CHAIN: ChainId = ChainId(7);
const EPOCH: ChainVersion = ChainVersion(2);
const PAGE: usize = 256;
const KEYS: usize = PAGE + 3;

struct Directory(PathBuf);

impl Directory {
    fn open(&self, name: &str) -> Result<Arc<ChunkEngine>> {
        Ok(Arc::new(ChunkEngine::open_with_config(
            &self.0.join(name),
            EngineConfig {
                max_chunk: 4096,
                regions: 3,
            },
        )?))
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

fn key(index: usize) -> ChunkId {
    ChunkId::new((index as u32).to_be_bytes())
}

async fn update(
    chain: &Chain<SimTransport>,
    index: usize,
    sequence: u64,
    change: Mutation,
) -> Result<ChunkVer> {
    let request = RequestId {
        client: ClientId(1),
        channel: ChannelId(1),
        sequence: ChannelSeqNum(sequence),
    };
    chain
        .update(&key(index), request, change, FeatureFlags::DEFAULT)
        .await
}

#[tokio::test]
async fn paged_repair_resumes_after_lost_ack_and_never_discards_extra_records() -> Result<()> {
    let path =
        PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("resync-{}", std::process::id()));
    fs::create_dir(&path)?;
    let dir = Directory(path);
    let net = SimNetwork::new(11, Default::default())?;
    for node in [HEAD, MIDDLE, TAIL] {
        let disk = dir.open(&node.get().to_string())?;
        let replica = Replica::new(disk, CHAIN, EPOCH, node == TAIL);
        net.bind(node, move |msg| replica.handle(msg))?;
    }
    let transport = net.bind(CLIENT, |_| Err(ThreeFsError::unimplemented("client")))?;
    let peers = vec![HEAD, MIDDLE, TAIL];
    let stale = Chain::new(CHAIN, ChainVersion(1), peers.clone(), transport.clone())?;
    let chain = Chain::new(CHAIN, EPOCH, peers, transport)?;
    let put = |value: u32| Mutation::Write {
        offset: 0,
        data: value.to_be_bytes().to_vec().into(),
    };
    let rejected = update(&stale, 0, 1, put(999)).await.unwrap_err();
    assert_eq!(rejected.code(), StatusCode::VersionMismatch);
    assert_eq!(chain.read(HEAD, &key(0)).await?, None);
    let rejected = chain.resync(TAIL).await.unwrap_err();
    assert_eq!(rejected.code(), StatusCode::InvalidArgument);

    // Keep a quiescent copy of the old disk. Reopening it must replace one
    // stale version and install the missing keys on both sides of the cursor.
    assert_eq!(update(&chain, 0, 1, put(0)).await?, ChunkVer(1));
    net.crash(MIDDLE)?;
    let source = dir.0.join(MIDDLE.get().to_string());
    let snapshot = dir.0.join("old");
    fs::create_dir(&snapshot)?;
    for file in ["metadata.wal", "extents.bin"] {
        fs::copy(source.join(file), snapshot.join(file))?;
    }
    let current = Replica::new(dir.open(&MIDDLE.get().to_string())?, CHAIN, EPOCH, false);
    net.restart(MIDDLE, move |msg| current.handle(msg))?;
    assert_eq!(update(&chain, 0, 2, put(42)).await?, ChunkVer(2));
    for i in 1..KEYS {
        update(&chain, i, i as u64 + 2, put(i as u32)).await?;
    }
    let remove_id = KEYS as u64 + 2;
    update(&chain, PAGE, remove_id, Mutation::Remove).await?;
    assert_eq!(chain.verify().await?, KEYS);

    net.crash(MIDDLE)?;
    let replacement = dir.open("old")?;
    let replica = Replica::new(replacement.clone(), CHAIN, EPOCH, false);
    let count = replacement.clone();
    let link = Mutex::new(Some(net.clone()));
    net.restart(MIDDLE, move |msg| {
        let reply = replica.handle(msg)?;
        if count.used_slots() == PAGE
            && let Some(net) = link.lock().unwrap().take()
        {
            // The last image of the first page is durable. Lose just its ack.
            net.partition(MIDDLE, CLIENT);
        }
        Ok(reply)
    })?;
    let lost = chain.resync(MIDDLE).await.unwrap_err();
    assert_eq!(lost.code(), StatusCode::TimedOut);
    assert_eq!(replacement.used_slots(), PAGE);
    net.heal(MIDDLE, CLIENT);
    assert_eq!(chain.resync(MIDDLE).await?, KEYS - PAGE);
    assert_eq!(chain.resync(MIDDLE).await?, 0);
    assert_eq!(chain.verify().await?, KEYS);
    assert_eq!(
        chain.read(MIDDLE, &key(0)).await?.unwrap().as_ref(),
        42u32.to_be_bytes()
    );
    assert_eq!(chain.read(MIDDLE, &key(PAGE)).await?, None);
    assert_eq!(
        update(&chain, PAGE, remove_id, Mutation::Remove).await?,
        ChunkVer(2)
    );

    // An unexplained extra local key is evidence of divergent history.
    // Automatic repair must fail closed and leave it available to inspect.
    let extra = key(KEYS);
    let image = replacement.get(&key(1))?.read()?;
    replacement.put(extra.clone(), ChunkVer(1), &image)?;
    let error = chain.resync(MIDDLE).await.unwrap_err();
    assert_eq!(error.code(), StatusCode::ChecksumMismatch);
    assert_eq!(replacement.get(&extra)?.read()?, image);
    Ok(())
}
