//! cargo run --release --locked -p threefs-storage --features io-uring \
//!     --example cold_reads -- MODE BYTES KEYS CONCURRENCY ROUNDS \
//!     [CHANGES [RANGE]]
//! Closed-loop reads that miss every replica's cache, on three disk-backed
//! loopback replicas. Compare a build with the feature to one without it.
//!
//! * `cold` reads each key once from each replica, then reopens the chain and
//!   drops the page cache for the next round. Every read reaches the disk.
//! * `repeat` starts cold, then reads random keys for ROUNDS seconds. With more
//!   data than the 64 MiB replica cache, it shows whether the page cache is put
//!   to use. The first line covers the first second, the other the last second.
//!
//! CHANGES overwrites of 4 KiB follow each value, which large values keep as
//! patches. With RANGE, reads are of so many bytes at a random offset. An
//! earlier read of each key has then left the checksums of its blocks in memory,
//! but no data.
//!
//! Values are checked outside the latency samples. CPU is the whole process,
//! client included, from `/proc/self/stat`. Needs root to drop the page cache.
//! COLD_READS_DIR chooses the filesystem, which must support direct I/O.

use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use threefs_core::{
    ChannelId, ChannelSeqNum, ChunkId, ClientId, FeatureFlags, NodeId, Result, StatusCode,
    ThreeFsError,
};
use threefs_storage::{LocalChain, Mutation, ReadRange, RequestId};

const NODES: u32 = 3;
const WRITERS: u32 = 64;

struct Random(u64);

impl Random {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
}

fn value(key: u32, bytes: usize) -> Bytes {
    let mut random = Random(key.into());
    let mut value: Vec<u8> = (0..bytes.div_ceil(8))
        .flat_map(|_| random.next().to_le_bytes())
        .collect();
    value.truncate(bytes);
    value.into()
}

const CHANGE: usize = 4096;

/// What overwrites a value, oldest first.
fn changes(key: u32, bytes: usize, count: u32) -> Vec<(usize, Bytes)> {
    let mut random = Random(!u64::from(key));
    (0..count)
        .map(|n| {
            let at = random.next() as usize % (bytes - CHANGE);
            (at, value(key ^ (n + 1) << 16, CHANGE))
        })
        .collect()
}

/// User and system time of this process, in ticks of 10 ms.
fn cpu() -> Duration {
    let stat = fs::read_to_string("/proc/self/stat").expect("needs Linux");
    let fields = stat.rsplit(')').next().unwrap().split_whitespace();
    let ticks: u64 = fields
        .skip(11)
        .take(2)
        .map(|t| t.parse::<u64>().unwrap())
        .sum();
    Duration::from_millis(ticks * 10)
}

struct Load {
    local: LocalChain,
    /// What to read in order, or nothing to pick at random until the deadline.
    order: Vec<u32>,
    next: AtomicUsize,
    keys: u32,
    values: Arc<[Bytes]>,
    range: Option<usize>,
    started: Instant,
    deadline: Duration,
}

/// Completion times and latencies of one lane.
async fn lane(load: Arc<Load>, seed: u64) -> Result<Vec<(Duration, Duration)>> {
    let mut random = Random(seed);
    let mut samples = Vec::new();
    loop {
        let pick = if load.order.is_empty() {
            if load.started.elapsed() > load.deadline {
                return Ok(samples);
            }
            (random.next() % u64::from(load.keys * NODES)) as u32
        } else {
            match load.order.get(load.next.fetch_add(1, Ordering::Relaxed)) {
                Some(&pick) => pick,
                None => return Ok(samples),
            }
        };
        let (key, node) = (pick / NODES, NodeId(1 + pick % NODES));
        let id = ChunkId::new(key.to_be_bytes());
        let started = Instant::now();
        let want = &load.values[key as usize];
        let (got, want) = if let Some(len) = load.range {
            let at = random.next() as usize % (want.len() - len + 1);
            let range = ReadRange {
                id,
                offset: at as u32,
                len: len as u32,
            };
            let mut got = load.local.chain().read_batch(node, &[range]).await?;
            (got.remove(0), want.slice(at..at + len))
        } else {
            (load.local.chain().read(node, &id).await?, want.clone())
        };
        samples.push((load.started.elapsed(), started.elapsed()));
        if got != Some(want) {
            return Err(ThreeFsError::new(
                StatusCode::ChecksumMismatch,
                format!("wrong bytes for key {key} on {node:?}"),
            ));
        }
    }
}

async fn run(load: Load, width: usize) -> Result<Vec<(Duration, Duration)>> {
    let load = Arc::new(load);
    let lanes: Vec<_> = (0..width)
        .map(|i| tokio::spawn(lane(Arc::clone(&load), i as u64)))
        .collect();
    let mut samples = Vec::new();
    for lane in lanes {
        samples.extend(lane.await.expect("lane panicked")?);
    }
    Ok(samples)
}

fn report(label: &str, mut latencies: Vec<Duration>, wall: Duration, cpu: Option<Duration>) {
    latencies.sort_unstable();
    let count = latencies.len();
    let us = |p: usize| latencies[(count * p).div_ceil(100) - 1].as_micros();
    let cpu = cpu.map_or(String::new(), |cpu| {
        format!("{:.1}", cpu.as_secs_f64() * 1e6 / count as f64)
    });
    let rate = count as f64 / wall.as_secs_f64();
    println!("{label},{count},{rate:.0},{},{},{cpu}", us(50), us(99));
}

async fn fill(root: &Path, bytes: usize, keys: u32, layers: u32) -> Result<()> {
    let local = Arc::new(LocalChain::open(root).await?);
    let writers: Vec<_> = (0..WRITERS)
        .map(|writer| {
            let local = Arc::clone(&local);
            tokio::spawn(async move {
                let mut sequence = 0;
                for key in (writer..keys).step_by(WRITERS as usize) {
                    let whole = (0, value(key, bytes));
                    for (at, data) in [whole].into_iter().chain(changes(key, bytes, layers)) {
                        sequence += 1;
                        let request = RequestId {
                            client: ClientId(1),
                            channel: ChannelId(writer as u16),
                            sequence: ChannelSeqNum(sequence),
                        };
                        let write = Mutation::Write {
                            offset: at as u32,
                            data,
                        };
                        let id = ChunkId::new(key.to_be_bytes());
                        let flags = FeatureFlags::DEFAULT;
                        local.chain().update(&id, request, write, flags).await?;
                    }
                }
                Result::Ok(())
            })
        })
        .collect();
    for writer in writers {
        writer.await.expect("writer panicked")?;
    }
    Ok(())
}

struct Shape {
    bytes: usize,
    keys: u32,
    width: usize,
    rounds: u64,
    layers: u32,
    range: Option<usize>,
}

async fn measure(root: &Path, mode: &str, shape: Shape) -> Result<()> {
    let Shape {
        bytes,
        keys,
        width,
        rounds,
        layers,
        range,
    } = shape;
    let values: Arc<[Bytes]> = (0..keys)
        .map(|key| {
            let mut value = Vec::from(value(key, bytes));
            for (at, data) in changes(key, bytes, layers) {
                value[at..at + CHANGE].copy_from_slice(&data);
            }
            value.into()
        })
        .collect();
    fill(root, bytes, keys, layers).await?;
    let open = || async {
        let local = LocalChain::open(root).await?;
        if let Some(len) = range {
            for pick in 0..keys * NODES {
                let range = ReadRange {
                    id: ChunkId::new((pick / NODES).to_be_bytes()),
                    offset: 0,
                    len: len as u32,
                };
                let node = NodeId(1 + pick % NODES);
                local.chain().read_batch(node, &[range]).await?;
            }
        }
        // Everything written is durable, so these pages are clean.
        fs::write("/proc/sys/vm/drop_caches", "3")?;
        Result::Ok(local)
    };
    let mut random = Random(rounds);
    let load = |local, order, deadline| Load {
        local,
        order,
        next: AtomicUsize::new(0),
        keys,
        values: Arc::clone(&values),
        range,
        started: Instant::now(),
        deadline,
    };
    let part = range.unwrap_or(bytes);
    let label = format!("{mode},{bytes},{keys},{width},{layers},{part}");
    if mode == "cold" {
        let (mut latencies, mut wall, mut used) = (Vec::new(), Duration::ZERO, Duration::ZERO);
        for _ in 0..rounds {
            let mut order: Vec<_> = (0..keys * NODES).collect();
            for i in (1..order.len()).rev() {
                order.swap(i, (random.next() % (i as u64 + 1)) as usize);
            }
            let local = open().await?;
            let (started, before) = (Instant::now(), cpu());
            let samples = run(load(local, order, Duration::ZERO), width).await?;
            wall += started.elapsed();
            used += cpu() - before;
            latencies.extend(samples.into_iter().map(|(_, latency)| latency));
        }
        report(&label, latencies, wall, Some(used));
    } else {
        let deadline = Duration::from_secs(rounds);
        let samples = run(load(open().await?, Vec::new(), deadline), width).await?;
        for second in [0, rounds - 1] {
            let latencies: Vec<_> = samples
                .iter()
                .filter(|(at, _)| at.as_secs() == second)
                .map(|&(_, latency)| latency)
                .collect();
            let label = format!("{label},second {}", second + 1);
            report(&label, latencies, Duration::from_secs(1), None);
        }
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let usage = || {
        ThreeFsError::new(
            StatusCode::InvalidArgument,
            "usage: cold_reads cold|repeat BYTES KEYS CONCURRENCY ROUNDS [CHANGES [RANGE]]",
        )
    };
    let args: Vec<_> = std::env::args().skip(1).collect();
    let [mode, numbers @ ..] = &args[..] else {
        return Err(usage());
    };
    let numbers: Vec<u32> = numbers
        .iter()
        .enumerate()
        .map(|(i, n)| n.parse().ok().filter(|&n| n > 0 || i == 4))
        .collect::<Option<_>>()
        .ok_or_else(usage)?;
    let [bytes, keys, width, rounds, ref more @ ..] = numbers[..] else {
        return Err(usage());
    };
    let (layers, range) = match *more {
        [] => (0, None),
        [layers] => (layers, None),
        [layers, range] if range <= bytes => (layers, Some(range as usize)),
        _ => return Err(usage()),
    };
    if layers > 0 && bytes as usize <= CHANGE {
        return Err(usage());
    }
    if !matches!(mode.as_str(), "cold" | "repeat") || keys > 4000 {
        return Err(usage());
    }
    let parent = std::env::var_os("COLD_READS_DIR").map_or_else(
        || Path::new(env!("CARGO_MANIFEST_DIR")).join("../../artifacts"),
        std::path::PathBuf::from,
    );
    fs::create_dir_all(&parent)?;
    let root = parent.join(format!("cold-reads-{}", std::process::id()));
    fs::create_dir(&root)?;
    let shape = Shape {
        bytes: bytes as usize,
        keys,
        width: width as usize,
        rounds: rounds.into(),
        layers,
        range,
    };
    let result = measure(&root, mode, shape).await;
    fs::remove_dir_all(&root)?;
    result
}
