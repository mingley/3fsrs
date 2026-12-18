//! cargo run --release --locked -p threefs-storage --example read_batch -- 0
//! Run orders 0 through 3 as a block. Each variant appears once in each
//! position and follows every other variant once per block.
//! All variants replay the same trace against the middle replica over TCP.
//! A sample times a whole four-range wave, including scalar slicing. Wall time
//! sums those samples. Trace construction, warmup, byte checks and scrub are
//! untimed. Logical bytes include duplicates. Percentiles use nearest ranks.

use std::fs;
use std::path::Path;
use std::time::Instant;

use bytes::Bytes;
use threefs_core::{
    ChannelId, ChannelSeqNum, ChunkId, ChunkVer, ClientId, FeatureFlags, NodeId, Result,
    StatusCode, ThreeFsError,
};
use threefs_net::TcpMesh;
use threefs_storage::{Chain, LocalChain, Mutation, ReadRange, RequestId};

const NODE: NodeId = NodeId(2);
const KEYS: usize = 16;
const PAGE: usize = 4096;
const WIDTH: usize = 4;
const WARMUP: usize = 8;
const SAMPLES: usize = 100;

#[derive(Clone, Copy)]
enum Variant {
    Serial,
    Parallel,
    Ranged,
    Batch,
}

use Variant::{Batch, Parallel, Ranged, Serial};

// Four-treatment Williams design. Each process runs one row for every case.
const ORDERS: [[Variant; 4]; 4] = [
    [Serial, Parallel, Batch, Ranged],
    [Parallel, Ranged, Serial, Batch],
    [Ranged, Batch, Parallel, Serial],
    [Batch, Serial, Ranged, Parallel],
];

struct Wave {
    ranges: [ReadRange; WIDTH],
    expected: [Bytes; WIDTH],
}

fn draw(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

async fn seed(chain: &Chain<TcpMesh>, first: usize, size: usize) -> Result<Vec<(ChunkId, Bytes)>> {
    let mut keys = Vec::with_capacity(KEYS);
    for index in first..first + KEYS {
        let id = ChunkId::new((index as u32).to_le_bytes());
        let mut state = index as u64 + 1;
        let mut value = vec![0; size];
        for word in value.as_chunks_mut::<8>().0 {
            *word = draw(&mut state).to_le_bytes();
        }
        let value = Bytes::from(value);
        let request = RequestId {
            client: ClientId(1),
            channel: ChannelId(1),
            sequence: ChannelSeqNum(index as u64 + 1),
        };
        let op = Mutation::Write {
            offset: 0,
            data: value.clone(),
        };
        if chain
            .update(&id, request, op, FeatureFlags::DEFAULT)
            .await?
            != ChunkVer(1)
        {
            return Err(ThreeFsError::new(
                StatusCode::VersionMismatch,
                "expected fresh key",
            ));
        }
        if chain.read(NODE, &id).await?.as_ref() != Some(&value) {
            return Err(ThreeFsError::new(
                StatusCode::ChecksumMismatch,
                "seed readback",
            ));
        }
        keys.push((id, value));
    }
    Ok(keys)
}

fn trace(keys: &[(ChunkId, Bytes)], len: usize, hot: bool) -> Vec<Wave> {
    let mut rng = 0x8e9f_52d1_61ac_120b;
    let pages = keys[0].1.len() / PAGE;
    let mut waves = Vec::with_capacity(WARMUP + SAMPLES);
    for _ in 0..WARMUP + SAMPLES {
        let picks: [(usize, usize); WIDTH] = if hot {
            // Two overlapping 4 KiB windows requested twice, spanning 6 KiB.
            let base = (draw(&mut rng) as usize % (pages - 1)) * PAGE;
            [0, PAGE / 2, 0, PAGE / 2].map(|delta| (0, base + delta))
        } else {
            // Draw distinct keys without replacement and page-aligned starts.
            let mut pool: [usize; KEYS] = std::array::from_fn(|i| i);
            std::array::from_fn(|i| {
                pool.swap(i, i + draw(&mut rng) as usize % (KEYS - i));
                let page = draw(&mut rng) as usize % (pages - len / PAGE + 1);
                (pool[i], page * PAGE)
            })
        };
        waves.push(Wave {
            ranges: picks.map(|(key, offset)| ReadRange {
                id: keys[key].0.clone(),
                offset: offset as u32,
                len: len as u32,
            }),
            expected: picks.map(|(key, offset)| keys[key].1.slice(offset..offset + len)),
        });
    }
    waves
}

async fn scalar(chain: &Chain<TcpMesh>, range: &ReadRange) -> Result<Option<Bytes>> {
    let start = range.offset as usize;
    let end = start + range.len as usize;
    Ok(chain
        .read(NODE, &range.id)
        .await?
        .map(|value| value.slice(start.min(value.len())..end.min(value.len()))))
}

async fn execute(
    chain: &Chain<TcpMesh>,
    variant: Variant,
    ranges: &[ReadRange; WIDTH],
) -> Result<Vec<Option<Bytes>>> {
    match variant {
        Serial => {
            let mut replies = Vec::with_capacity(WIDTH);
            for r in ranges {
                replies.push(scalar(chain, r).await?);
            }
            Ok(replies)
        }
        Parallel | Ranged => {
            let one = async |range: &ReadRange| -> Result<Option<Bytes>> {
                if matches!(variant, Ranged) {
                    let mut reply = chain.read_batch(NODE, std::slice::from_ref(range)).await?;
                    assert_eq!(reply.len(), 1);
                    Ok(reply.pop().unwrap())
                } else {
                    scalar(chain, range).await
                }
            };
            let [a, b, c, d] = ranges;
            let (a, b, c, d) = tokio::try_join!(
                biased;
                one(a),
                one(b),
                one(c),
                one(d)
            )?;
            Ok(vec![a, b, c, d])
        }
        Batch => chain.read_batch(NODE, ranges).await,
    }
}

async fn run(root: &Path, order: usize) -> Result<()> {
    let local = LocalChain::open(root).await?;
    let chain = local.chain();
    let large = seed(chain, 0, 128 * PAGE).await?;
    let small = seed(chain, KEYS, PAGE).await?;
    let medium = seed(chain, 2 * KEYS, 32 * PAGE).await?;

    let mut rows = Vec::new();
    for (workload, keys, len, hot) in [
        ("full_4k", &small, PAGE, false),
        ("full_128k", &medium, 32 * PAGE, false),
        ("random_4k", &large, PAGE, false),
        ("hot_overlap_4k", &large, PAGE, true),
    ] {
        let waves = trace(keys, len, hot);
        for (position, variant) in ORDERS[order].into_iter().enumerate() {
            let name = match variant {
                Serial => "serial",
                Parallel => "parallel",
                Ranged => "ranged",
                Batch => "batch",
            };
            let mut samples = Vec::with_capacity(SAMPLES);
            for (index, wave) in waves.iter().enumerate() {
                let start = Instant::now();
                let replies = execute(chain, variant, &wave.ranges).await?;
                let ns = start.elapsed().as_nanos();
                if !replies
                    .iter()
                    .map(Option::as_ref)
                    .eq(wave.expected.iter().map(Some))
                {
                    return Err(ThreeFsError::new(
                        StatusCode::ChecksumMismatch,
                        format!("{workload} {name} wave {index} returned wrong bytes or order"),
                    ));
                }
                if index >= WARMUP {
                    samples.push(ns);
                }
            }
            samples.sort_unstable();
            let rank = |p: usize| samples[(samples.len() * p).div_ceil(100) - 1];
            let value = keys[0].1.len();
            let ranges = samples.len() * WIDTH;
            rows.push(format!(
                "{order},{position},{workload},{name},{value},{WIDTH},{len},{WARMUP},{SAMPLES},{ranges},{},{},{},{},{},{}",
                ranges * len, samples.iter().sum::<u128>(), rank(50), rank(95), rank(99), rank(100)
            ));
        }
    }
    if chain.verify().await? != 3 * KEYS {
        return Err(ThreeFsError::new(
            StatusCode::ChecksumMismatch,
            "unexpected key count after scrub",
        ));
    }
    println!(
        "order,position,workload,variant,value_B,width,range_B,warmup_waves,samples,ranges,logical_B,wall_ns,p50_ns,p95_ns,p99_ns,max_ns"
    );
    for row in rows {
        println!("{row}");
    }
    Ok(())
}

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let order = args
        .next()
        .unwrap_or_else(|| "0".into())
        .parse::<usize>()
        .ok()
        .filter(|&i| i < ORDERS.len() && args.next().is_none())
        .ok_or_else(|| {
            ThreeFsError::new(StatusCode::InvalidArgument, "usage: read_batch [0..3]")
        })?;
    let artifacts = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../artifacts");
    fs::create_dir_all(&artifacts)?;
    let root = artifacts.join(format!("read-batch-{}", std::process::id()));
    fs::create_dir(&root)?;
    let result = run(&root, order).await;
    fs::remove_dir_all(&root)?;
    result
}
