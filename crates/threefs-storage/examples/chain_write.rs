//! cargo run --release --locked -p threefs-storage --example chain_write
//! Three disk-backed loopback peers. Each wave overwrites one or four distinct
//! keys, with a single outstanding request per key and a fixed channel per key.
//! Wall time sums update waves only. Per-request latencies use nearest ranks.
//! Payload generation, warmup, readback and the final scrub are untimed.

use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

use bytes::Bytes;
use threefs_core::{
    ChannelId, ChannelSeqNum, ChunkId, ChunkVer, ClientId, FeatureFlags, NodeId, Result,
    StatusCode, ThreeFsError,
};
use threefs_storage::{LocalChain, Mutation, RequestId};

const WARMUP: usize = 8;
const WRITES: usize = 32;

// Reproducible, distinct payloads in the same order at both widths.
fn value(index: usize, size: usize) -> Bytes {
    let mut state = index as u64 + 1;
    let mut bytes = vec![0; size];
    for word in bytes.as_chunks_mut::<8>().0 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        *word = state.to_be_bytes();
    }
    bytes.into()
}

async fn run(root: &Path, size: usize, width: usize) -> Result<()> {
    let local = LocalChain::open(root).await?;
    let chain = local.chain();
    let keys: Vec<_> = (0..width).map(|i| ChunkId::new([i as u8])).collect();
    let mut elapsed = Duration::ZERO;
    let mut samples = Vec::with_capacity(WRITES);

    for first in (0..WARMUP + WRITES).step_by(width) {
        let values: Vec<_> = (first..first + width).map(|i| value(i, size)).collect();
        let sequence = first / width + 1;
        let write = async |lane: usize| -> Result<Duration> {
            let request = RequestId {
                client: ClientId(1),
                channel: ChannelId(lane as u16 + 1),
                sequence: ChannelSeqNum(sequence as u64),
            };
            let op = Mutation::Write {
                offset: 0,
                data: values[lane].clone(),
            };
            let start = Instant::now();
            let version = chain
                .update(&keys[lane], request, op, FeatureFlags::DEFAULT)
                .await?;
            let latency = start.elapsed();
            if version != ChunkVer(sequence as u32) {
                return Err(ThreeFsError::new(
                    StatusCode::VersionMismatch,
                    format!("key {lane}, expected version {sequence}, got {version:?}"),
                ));
            }
            Ok(latency)
        };

        if first == WARMUP {
            elapsed = Duration::ZERO;
            samples.clear();
        }
        let start = Instant::now();
        if width == 1 {
            samples.push(write(0).await?);
        } else {
            let (a, b, c, d) = tokio::try_join!(write(0), write(1), write(2), write(3))?;
            samples.extend([a, b, c, d]);
        }
        elapsed += start.elapsed();

        for (lane, key) in keys.iter().enumerate() {
            for node in [NodeId(1), NodeId(2), NodeId(3)] {
                if chain.read(node, key).await?.as_ref() != Some(&values[lane]) {
                    return Err(ThreeFsError::new(
                        StatusCode::ChecksumMismatch,
                        format!("wrong value on {node:?} for key {lane}, version {sequence}"),
                    ));
                }
            }
        }
    }

    if chain.verify().await? != width {
        return Err(ThreeFsError::new(
            StatusCode::ChecksumMismatch,
            "unexpected key count after scrub",
        ));
    }
    assert_eq!(samples.len(), WRITES);
    samples.sort_unstable();
    let ns = |p: usize| samples[(samples.len() * p).div_ceil(100) - 1].as_nanos();
    println!(
        "{size},{width},{WARMUP},{},{},{},{},{},{}",
        samples.len(),
        size * samples.len(),
        elapsed.as_nanos(),
        ns(50),
        ns(95),
        ns(100)
    );
    Ok(())
}

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<()> {
    let artifacts = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../artifacts");
    fs::create_dir_all(&artifacts)?;
    let root = artifacts.join(format!("chain-write-{}", std::process::id()));
    println!(
        "value_B,width,warmup,successful_writes,logical_B,update_wall_ns,p50_ns,p95_ns,max_ns"
    );
    for size in [4096, 524288] {
        for width in [1, 4] {
            fs::create_dir(&root)?;
            let result = run(&root, size, width).await;
            fs::remove_dir_all(&root)?;
            result?;
        }
    }
    Ok(())
}
