//! Small writes of large chunks, which the members store and forward as patches.

mod cluster;

use std::fs;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use bytes::Bytes;
use cluster::scratch;
use threefs_chunk::{ChunkEngine, EngineConfig, MAX_LAYERS};
use threefs_core::{
    ChannelId, ChannelSeqNum, ChunkId, ChunkVer, ClientId, FeatureFlags, NodeId, Result, StatusCode,
};
use threefs_storage::{LocalChain, Mutation, RequestId};

const NODES: [NodeId; 3] = [NodeId(1), NodeId(2), NodeId(3)];
const SIZE: usize = 500_000;
const CONFIG: EngineConfig = EngineConfig {
    max_chunk: 1 << 20,
    regions: 256,
};

struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % n as u64) as usize
    }
}

fn key(n: usize) -> ChunkId {
    ChunkId::new([n as u8 + 1])
}

fn request(channel: u16, sequence: u64) -> RequestId {
    RequestId {
        client: ClientId(1),
        channel: ChannelId(channel),
        sequence: ChannelSeqNum(sequence),
    }
}

fn overwrite(data: &mut Vec<u8>, offset: usize, new: &[u8]) {
    data.resize(data.len().max(offset + new.len()), 0);
    data[offset..offset + new.len()].copy_from_slice(new);
}

async fn update(
    chain: &LocalChain,
    n: usize,
    sequence: u64,
    op: Mutation,
    flags: FeatureFlags,
) -> Result<ChunkVer> {
    let request = request(1, sequence);
    chain.chain().update(&key(n), request, op, flags).await
}

async fn check(chain: &LocalChain, n: usize, data: &[u8], rng: &mut Rng) -> Result<()> {
    for node in NODES {
        let start = rng.below(data.len());
        let range = threefs_storage::ReadRange {
            id: key(n),
            offset: start as u32,
            len: 1 + rng.below(20_000) as u32,
        };
        let end = data.len().min(start + range.len as usize);
        let parts = chain.chain().read_batch(node, &[range]).await?;
        assert_eq!(parts[0].as_deref(), Some(&data[start..end]));
        let whole = chain.chain().read(node, &key(n)).await?;
        assert_eq!(whole.as_deref(), Some(data));
    }
    Ok(())
}

/// The layers of a chunk on each closed disk, after comparing their bytes.
fn layers(root: &Path, n: usize) -> [usize; 3] {
    let chunks = [1, 2, 3].map(|node: u32| {
        let engine = ChunkEngine::open_with_config(&root.join(node.to_string()), CONFIG).unwrap();
        let chunk = engine.get(&key(n)).unwrap();
        (chunk.read().unwrap(), chunk.layers())
    });
    assert!(chunks.iter().all(|c| c.0 == chunks[0].0));
    chunks.map(|c| c.1)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn small_writes_agree_with_plain_buffers_across_restarts() -> Result<()> {
    let root = scratch("patches");
    let _scratch = Scratch(root.clone());
    let mut rng = Rng(88_172_645_463_325_252);
    let mut model: Vec<Vec<u8>> = (0..3).map(|n| vec![n as u8; SIZE]).collect();
    let mut chain = LocalChain::open(&root).await?;
    for (n, data) in model.iter().enumerate() {
        let put = Mutation::Put(data.clone().into());
        let flags = FeatureFlags::DEFAULT;
        update(&chain, n, 1, put, flags).await?;
    }
    let mut patched = 0;
    for step in 2..150u64 {
        let n = rng.below(3);
        let len = model[n].len();
        let offset = [rng.below(len), len, 0, 8192 * rng.below(8)][rng.below(4)];
        let limit = [10, 5000, 40_000][rng.below(3)];
        let size = 1 + rng.below(limit);
        let new: Vec<u8> = (0..size).map(|i| (i as u64 + step) as u8).collect();
        let op = Mutation::Write {
            offset: offset as u32,
            data: Bytes::from(new.clone()),
        };
        let flags = match rng.below(2) {
            0 => FeatureFlags::DEFAULT,
            _ => FeatureFlags::SKIP_DEDUPLICATION,
        };
        let first = update(&chain, n, step, op.clone(), flags);
        let version = first.await?;
        overwrite(&mut model[n], offset, &new);
        if !flags.contains(FeatureFlags::SKIP_DEDUPLICATION) {
            let again = update(&chain, n, step, op, flags);
            assert_eq!(again.await?, version);
        }
        check(&chain, n, &model[n], &mut rng).await?;
        if step % 25 == 0 {
            assert_eq!(chain.chain().verify().await?, 3);
            drop(chain);
            patched += (0..3).filter(|&n| layers(&root, n)[0] > 0).count();
            chain = LocalChain::open(&root).await?;
            for (n, data) in model.iter().enumerate() {
                check(&chain, n, data, &mut rng).await?;
            }
        }
    }
    assert!(patched > 5, "{patched}");
    Ok(())
}

/// Change a byte of the base extent, in a block that `offset` falls in.
fn rot(root: &Path, node: u32, offset: usize) {
    let dir = root.join(node.to_string());
    let at = {
        let engine = ChunkEngine::open_with_config(&dir, CONFIG).unwrap();
        engine.get(&key(0)).unwrap().meta().position
    };
    let file = fs::File::options()
        .write(true)
        .open(dir.join("extents.bin"))
        .unwrap();
    let at = CONFIG.offset(at) + offset as u64;
    file.write_all_at(b"rotten", at).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn patches_neither_hide_damage_nor_need_an_intact_successor() -> Result<()> {
    let root = scratch("patch-damage");
    let _scratch = Scratch(root.clone());
    let mut data = vec![b'-'; SIZE];
    let write = async |chain: &LocalChain, n: u64, offset: usize| {
        let op = Mutation::Write {
            offset: offset as u32,
            data: Bytes::from(vec![n as u8; 100]),
        };
        let flags = FeatureFlags::DEFAULT;
        update(chain, 0, n, op, flags).await
    };
    let chain = LocalChain::open(&root).await?;
    let put = Mutation::Put(data.clone().into());
    let flags = FeatureFlags::DEFAULT;
    update(&chain, 0, 1, put, flags).await?;
    assert_eq!(write(&chain, 2, 9000).await?, ChunkVer(2));
    overwrite(&mut data, 9000, &[2; 100]);
    drop(chain);
    assert_eq!(layers(&root, 0), [1; 3]);

    // The middle gets patches until it writes the chunk whole again. It finds the
    // damage then, and takes the complete image.
    rot(&root, 2, 400_000);
    let chain = LocalChain::open(&root).await?;
    let last = 3 + MAX_LAYERS as u64;
    for n in 3..=last {
        let offset = 1000 * n as usize;
        assert_eq!(write(&chain, n, offset).await?, ChunkVer(n as u32));
        overwrite(&mut data, offset, &[n as u8; 100]);
        let middle = chain.chain().read(NODES[1], &key(0)).await;
        if n < last - 1 {
            assert_eq!(middle.unwrap_err().code(), StatusCode::ChecksumMismatch);
        }
        for node in [NODES[0], NODES[2]] {
            let read = chain.chain().read(node, &key(0)).await?;
            assert_eq!(read.as_deref(), Some(&data[..]));
        }
    }
    let middle = chain.chain().read(NODES[1], &key(0)).await?;
    assert_eq!(middle.as_deref(), Some(&data[..]));
    assert_eq!(chain.chain().verify().await?, 1);
    drop(chain);

    // The head must know the block that it changes, so this one cannot go on. It
    // says so, and the version stays.
    rot(&root, 1, 300_000);
    let chain = LocalChain::open(&root).await?;
    let error = write(&chain, 99, 300_001).await.unwrap_err();
    assert_eq!(error.code(), StatusCode::ChecksumMismatch);
    let tail = chain.chain().read_versioned(NODES[2], &key(0)).await?;
    assert_eq!(tail.version, ChunkVer(last as u32));
    Ok(())
}
