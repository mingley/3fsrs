//! cargo run --release --locked -p threefs-storage --features io-uring \
//!     --example networked_reads -- cold|repeat BYTES KEYS ROUNDS CALLERS...
//! Closed-loop reads from three storage servers of one chain over loopback TCP.
//! The servers share one process. The clients run in a second one, so that CPU
//! counts the servers alone. Compare a build with the feature to one without.
//!
//! * `cold` reads each key once from each server. Before every round the servers
//!   restart and the page cache is dropped, so every read reaches the disk.
//! * `repeat` starts like that and then reads random keys for ROUNDS seconds. It
//!   reports every second, to show how fast the page cache comes to help.
//!
//! Needs root to drop the page cache. TMPDIR chooses the filesystem, which must
//! support direct I/O. CPU has a resolution of 10 ms per round.

#[path = "../tests/cluster/mod.rs"]
mod cluster;

use std::fs;
use std::net::SocketAddr;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use cluster::{CHAIN, Cluster, Pool, tag};
use threefs_chunk::EngineConfig;
use threefs_core::{ChainVersion, ChunkId, NodeId};
use threefs_net::{TcpTransport, Transport};
use threefs_proto::services::{ChainEpoch, ChunkRange, ReadChunks, RpcRequest, WriteChunk};

type Result<T, E = Box<dyn std::error::Error + Send + Sync>> = std::result::Result<T, E>;

const NODES: usize = 3;
const WRITERS: usize = 64;
/// As in `ClientConfig::default`.
const CONNECTIONS: usize = 2;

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

/// The key at the start and the end. Checksums on the way cover the rest.
fn value(key: usize, bytes: usize) -> Bytes {
    let mut random = Random(key as u64);
    let words = bytes.div_ceil(8);
    let word = |i| {
        let filler = random.next();
        if i == 0 || i + 1 == words {
            key as u64
        } else {
            filler
        }
    };
    let data: Vec<u8> = (0..words).map(word).flat_map(u64::to_le_bytes).collect();
    Bytes::from(data).slice(..bytes)
}

fn is_value(key: usize, bytes: usize, data: &[u8]) -> bool {
    let key = (key as u64).to_le_bytes();
    data.len() == bytes && data[..8] == key && data[bytes - 8..] == key
}

fn id(key: usize) -> ChunkId {
    ChunkId::new((key as u32).to_be_bytes())
}

/// User and system time of this process.
fn cpu() -> Duration {
    let stat = fs::read_to_string("/proc/self/stat").expect("needs Linux");
    let fields = stat.rsplit(')').next().unwrap().split_whitespace();
    let ticks = fields.skip(11).take(2).map(|t| t.parse::<u64>().unwrap());
    Duration::from_millis(ticks.sum::<u64>() * 10)
}

fn report(label: &str, mut latencies: Vec<Duration>, wall: Duration) {
    latencies.sort_unstable();
    let count = latencies.len();
    let us = |p: usize| match count {
        0 => 0,
        _ => latencies[(count * p).div_ceil(100) - 1].as_micros(),
    };
    let rate = count as f64 / wall.as_secs_f64();
    print!("{label},{count},{rate:.0},{},{}", us(50), us(99));
}

struct Load {
    links: Vec<Vec<TcpTransport>>,
    at: ChainEpoch,
    bytes: usize,
    keys: usize,
    /// What to read in order, or nothing to pick at random until the deadline.
    order: Vec<usize>,
    next: AtomicUsize,
    started: Instant,
    deadline: Duration,
}

async fn lane(load: Arc<Load>, lane: usize) -> Result<Vec<(Duration, Duration)>> {
    let mut random = Random(lane as u64 ^ 0xabcd);
    let mut samples = Vec::new();
    loop {
        let pick = if load.order.is_empty() {
            if load.started.elapsed() >= load.deadline {
                return Ok(samples);
            }
            (random.next() % (load.keys * NODES) as u64) as usize
        } else {
            match load.order.get(load.next.fetch_add(1, Ordering::Relaxed)) {
                Some(&pick) => pick,
                None => return Ok(samples),
            }
        };
        let (key, node) = (pick / NODES, pick % NODES);
        let request = ReadChunks {
            at: load.at.clone(),
            ranges: vec![ChunkRange {
                chunk: id(key),
                offset: 0,
                len: load.bytes as u32,
            }],
        };
        let link = &load.links[node][lane % CONNECTIONS];
        let started = Instant::now();
        let reply = link.call(NodeId(0), request.encode_request(5)?).await?;
        let values = ReadChunks::decode_response(5, &reply)?.values;
        samples.push((load.started.elapsed(), started.elapsed()));
        let intact = matches!(&values[..], [Some(data)] if is_value(key, load.bytes, data));
        if !intact {
            return Err(format!("wrong bytes for key {key} on node {node}").into());
        }
    }
}

/// The second process.
async fn client(args: &[String]) -> Result<()> {
    let [mode, bytes, keys, rounds, callers, version, addresses @ ..] = args else {
        return Err("bad client arguments".into());
    };
    let (bytes, keys, callers) = (bytes.parse()?, keys.parse::<usize>()?, callers.parse()?);
    let mut links = Vec::new();
    for address in addresses {
        let address: SocketAddr = address.parse()?;
        let mut node = Vec::new();
        for _ in 0..CONNECTIONS {
            node.push(TcpTransport::connect(NodeId(99), NodeId(0), address).await?);
        }
        links.push(node);
    }
    let mut order = Vec::new();
    if mode == "cold" {
        let mut random = Random(std::process::id().into());
        order = (0..keys * NODES).collect();
        for i in (1..order.len()).rev() {
            order.swap(i, (random.next() % (i as u64 + 1)) as usize);
        }
    }
    let seconds: u64 = rounds.parse()?;
    let load = Arc::new(Load {
        links,
        at: ChainEpoch {
            chain: CHAIN,
            version: ChainVersion(version.parse()?),
        },
        bytes,
        keys,
        order,
        next: AtomicUsize::new(0),
        started: Instant::now(),
        deadline: Duration::from_secs(seconds),
    });
    let lanes: Vec<_> = (0..callers)
        .map(|i| tokio::spawn(lane(Arc::clone(&load), i)))
        .collect();
    let mut samples = Vec::new();
    for lane in lanes {
        samples.extend(lane.await??);
    }
    let wall = load.started.elapsed();
    let label = format!("{mode},{bytes},{keys},{callers}");
    if mode == "cold" {
        report(&label, samples.into_iter().map(|s| s.1).collect(), wall);
    } else {
        for second in 0..seconds {
            let during = samples.iter().filter(|s| s.0.as_secs() == second);
            let label = format!("{label},second {}", second + 1);
            report(
                &label,
                during.map(|s| s.1).collect(),
                Duration::from_secs(1),
            );
            println!();
        }
    }
    Ok(())
}

async fn fill(cluster: &Cluster, bytes: usize, keys: usize) -> Result<()> {
    let head = cluster.servers[&1].addresses().0;
    let at = cluster.at();
    let writers: Vec<_> = (0..WRITERS)
        .map(|writer| {
            let at = at.clone();
            tokio::spawn(async move {
                let pool = Pool::default();
                for (i, key) in (writer..keys).step_by(WRITERS).enumerate() {
                    let request = WriteChunk {
                        at: at.clone(),
                        chunk: id(key),
                        tag: tag(writer as u128 + 1, i as u64 + 1),
                        flags: 0,
                        offset: 0,
                        data: value(key, bytes),
                    };
                    pool.call(head, &request).await?;
                }
                Result::<()>::Ok(())
            })
        })
        .collect();
    for writer in writers {
        writer.await??;
    }
    Ok(())
}

async fn servers(args: &[String]) -> Result<()> {
    let [mode, bytes, keys, rounds, widths @ ..] = args else {
        return Err("usage: networked_reads cold|repeat BYTES KEYS ROUNDS CALLERS...".into());
    };
    let (size, count) = (bytes.parse::<usize>()?, keys.parse::<usize>()?);
    if !matches!(mode.as_str(), "cold" | "repeat") || size < 16 || widths.is_empty() {
        return Err("bad arguments".into());
    }
    let room = ((size + (16 << 10)) * count * 2).max(4 << 30) as u64;
    let layout = EngineConfig::with_capacity(1 << 20, room)?;
    let mut cluster = Cluster::with_layout("networked-reads", NODES as u32, layout).await?;
    fill(&cluster, size, count).await?;
    let passes = if mode == "cold" { rounds.parse()? } else { 1 };
    for _ in 0..passes {
        for callers in widths {
            for node in 1..=NODES as u32 {
                drop(cluster.servers.remove(&node));
            }
            for node in 1..=NODES as u32 {
                cluster.start(node).await?;
            }
            cluster.settle().await;
            // What was written is durable, so these pages are clean.
            fs::write("/proc/sys/vm/drop_caches", "3")?;
            let addresses = cluster
                .servers
                .values()
                .map(|s| s.addresses().0.to_string());
            let mut child = Command::new(std::env::current_exe()?);
            child.args(["client", mode, bytes, keys, rounds, callers]);
            child.arg(cluster.at().version.get().to_string());
            child.args(addresses).stdout(Stdio::piped());
            let before = cpu();
            let output = tokio::task::spawn_blocking(move || child.output()).await??;
            let used = cpu() - before;
            let text = String::from_utf8(output.stdout)?;
            if !output.status.success() {
                return Err(String::from_utf8_lossy(&output.stderr).into());
            }
            if mode == "cold" {
                let reads = (count * NODES) as f64;
                println!("{text},{:.1}", used.as_secs_f64() * 1e6 / reads);
            } else {
                print!("{text}");
            }
        }
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    match args.split_first() {
        Some((first, rest)) if first == "client" => client(rest).await,
        _ => servers(&args).await,
    }
}
