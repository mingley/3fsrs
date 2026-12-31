//! cargo run --release --locked -p threefs-storage --example chain_load -- \
//!     [seconds] [write|read|all] [value bytes] [concurrency]
//! Closed-loop load on three disk-backed loopback replicas. Each lane has one
//! outstanding operation. A write lane fully overwrites its own four keys in
//! turn, so no two lanes ever share a key. A read lane walks 64 clean keys and
//! rotates across all three replicas. Omitted arguments select the full matrix.
//!
//! Wall time runs from the common start until the last lane's final reply.
//! Every returned version and every byte read is checked inside that window
//! but outside the latency samples. After each case, every key is read back
//! from every replica, then the whole chain is scrubbed. Both are untimed.
//! Percentiles use nearest ranks. Set CHAIN_LOAD_DIR to choose the filesystem.
//! On tmpfs fsync is free and nothing survives a restart. Such a run bounds the
//! cost around the chunk store. It says nothing about durable throughput.

use std::fs;
use std::path::Path;
use std::time::{Duration, Instant};

use bytes::Bytes;
use threefs_core::{
    ChannelId, ChannelSeqNum, ChunkId, ChunkVer, ClientId, FeatureFlags, NodeId, Result,
    StatusCode, ThreeFsError,
};
use threefs_net::TcpMesh;
use threefs_storage::{Chain, LocalChain, Mutation, RequestId};
use tokio::sync::Barrier;

const NODES: [NodeId; 3] = [NodeId(1), NodeId(2), NodeId(3)];
const SIZES: [usize; 3] = [4096, 65536, 524288];
const WIDTHS: [usize; 4] = [1, 4, 16, 64];
const KEYS_PER_WRITER: usize = 4;
const READ_KEYS: usize = 64;
const PATTERNS: usize = 8;

fn wrong(message: String) -> ThreeFsError {
    ThreeFsError::new(StatusCode::ChecksumMismatch, message)
}

fn patterns(size: usize) -> Vec<Bytes> {
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    (0..PATTERNS)
        .map(|_| {
            let mut bytes = vec![0; size];
            for word in bytes.as_chunks_mut::<8>().0 {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                *word = state.to_be_bytes();
            }
            bytes.into()
        })
        .collect()
}

fn key(lane: usize, slot: usize) -> ChunkId {
    let mut id = [0; 4];
    id[..2].copy_from_slice(&(lane as u16).to_be_bytes());
    id[2..].copy_from_slice(&(slot as u16).to_be_bytes());
    ChunkId::new(id)
}

/// Adjacent lanes, keys and versions always carry different bytes.
fn pick(data: &[Bytes], lane: usize, slot: usize, version: u32) -> &Bytes {
    &data[(lane + 3 * slot + version as usize) % data.len()]
}

async fn put(
    chain: &Chain<TcpMesh>,
    data: &[Bytes],
    lane: usize,
    slot: usize,
    version: u32,
) -> Result<()> {
    let request = RequestId {
        client: ClientId(1),
        channel: ChannelId(lane as u16),
        sequence: ChannelSeqNum(u64::from(version)),
    };
    let op = Mutation::Write {
        offset: 0,
        data: pick(data, lane, slot, version).clone(),
    };
    let got = chain
        .update(&key(lane, slot), request, op, FeatureFlags::DEFAULT)
        .await?;
    if got != ChunkVer(version) {
        return Err(wrong(format!(
            "lane {lane} key {slot}: expected version {version}, got {got:?}"
        )));
    }
    Ok(())
}

async fn check(
    chain: &Chain<TcpMesh>,
    node: NodeId,
    id: &ChunkId,
    expected: &Bytes,
) -> Result<Duration> {
    let start = Instant::now();
    let value = chain.read(node, id).await?;
    let elapsed = start.elapsed();
    if value.as_ref() != Some(expected) {
        return Err(wrong(format!("wrong bytes for {id:?} on {node:?}")));
    }
    Ok(elapsed)
}

/// One lane per task, as separate clients would be. A lane reports its
/// samples and the final version of each key.
async fn lane(
    local: &LocalChain,
    data: &[Bytes],
    lane: usize,
    reads: bool,
    limit: Duration,
    begin: &Barrier,
) -> Result<(Vec<u128>, [u32; KEYS_PER_WRITER])> {
    let chain = local.chain();
    let mut versions = [1; KEYS_PER_WRITER];
    let mut samples = Vec::new();
    begin.wait().await;
    let start = Instant::now();
    for turn in 0.. {
        if start.elapsed() >= limit {
            break;
        }
        let elapsed = if reads {
            let slot = (lane * 7 + turn) % READ_KEYS;
            let node = NODES[(lane + turn) % NODES.len()];
            check(chain, node, &key(0, slot), pick(data, 0, slot, 1)).await?
        } else {
            let slot = turn % KEYS_PER_WRITER;
            versions[slot] += 1;
            let start = Instant::now();
            put(chain, data, lane, slot, versions[slot]).await?;
            start.elapsed()
        };
        samples.push(elapsed.as_nanos());
    }
    Ok((samples, versions))
}

async fn run(root: &Path, size: usize, width: usize, reads: bool, limit: Duration) -> Result<()> {
    let local = std::sync::Arc::new(LocalChain::open(root).await?);
    let data: std::sync::Arc<[Bytes]> = patterns(size).into();
    // Every timed write replaces a value of the same size and one receipt.
    let (lanes, slots) = if reads {
        (1, READ_KEYS)
    } else {
        (width, KEYS_PER_WRITER)
    };
    for lane in 0..lanes {
        for slot in 0..slots {
            put(local.chain(), &data, lane, slot, 1).await?;
        }
    }
    let mut versions = Vec::new();
    let begin = std::sync::Arc::new(Barrier::new(width + 1));
    let tasks: Vec<_> = (0..width)
        .map(|index| {
            let (local, data, begin) = (local.clone(), data.clone(), begin.clone());
            tokio::spawn(async move { lane(&local, &data, index, reads, limit, &begin).await })
        })
        .collect();
    begin.wait().await;
    let start = Instant::now();
    let mut samples = Vec::new();
    for task in tasks {
        let (times, last) = task.await.expect("load lane panicked")?;
        samples.extend(times);
        versions.push(last.to_vec());
    }
    let wall = start.elapsed();
    if reads {
        versions = vec![vec![1; READ_KEYS]];
    }

    for (lane, slots) in versions.iter().enumerate() {
        for (slot, &version) in slots.iter().enumerate() {
            for node in NODES {
                let expected = pick(&data, lane, slot, version);
                check(local.chain(), node, &key(lane, slot), expected).await?;
            }
        }
    }
    if local.chain().verify().await? != lanes * slots {
        return Err(wrong("unexpected key count after scrub".into()));
    }

    samples.sort_unstable();
    let us = |p: usize| samples[(samples.len() * p).div_ceil(100) - 1] / 1000;
    let rate = samples.len() as f64 / wall.as_secs_f64();
    println!(
        "{},{size},{width},{},{},{rate:.0},{:.1},{},{},{}",
        if reads { "read" } else { "write" },
        samples.len(),
        wall.as_micros(),
        rate * size as f64 / 1e6,
        us(50),
        us(99),
        us(100)
    );
    Ok(())
}

fn usage() -> ThreeFsError {
    ThreeFsError::new(
        StatusCode::InvalidArgument,
        "usage: chain_load [seconds] [write|read|all] [value bytes] [concurrency]",
    )
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args.len() > 4 {
        return Err(usage());
    }
    let number = |index: usize, range: std::ops::RangeInclusive<usize>| {
        args.get(index)
            .map(|text| {
                text.parse()
                    .ok()
                    .filter(|n| range.contains(n))
                    .ok_or_else(usage)
            })
            .transpose()
    };
    let limit = Duration::from_secs(number(0, 1..=60)?.unwrap_or(2) as u64);
    let modes: &[bool] = match args.get(1).map_or("all", String::as_str) {
        "write" => &[false],
        "read" => &[true],
        "all" => &[false, true],
        _ => return Err(usage()),
    };
    // Four live keys and a staged version of each writer's current key must
    // fit in the 4,096 slots of each store.
    let sizes = number(2, 8..=threefs_storage::MAX_VALUE)?.map_or(SIZES.to_vec(), |n| vec![n]);
    let widths = number(3, 1..=512)?.map_or(WIDTHS.to_vec(), |n| vec![n]);

    let artifacts = std::env::var_os("CHAIN_LOAD_DIR").map_or_else(
        || Path::new(env!("CARGO_MANIFEST_DIR")).join("../../artifacts"),
        std::path::PathBuf::from,
    );
    fs::create_dir_all(&artifacts)?;
    let root = artifacts.join(format!("chain-load-{}", std::process::id()));
    println!("mode,value_B,width,operations,wall_us,ops_per_s,MB_per_s,p50_us,p99_us,max_us");
    for &reads in modes {
        for &size in &sizes {
            for &width in &widths {
                fs::create_dir(&root)?;
                let result = run(&root, size, width, reads, limit).await;
                fs::remove_dir_all(&root)?;
                result?;
            }
        }
    }
    Ok(())
}
