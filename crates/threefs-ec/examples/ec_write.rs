//! cargo run --release --locked -p threefs-ec --example ec_write -- [rounds]
//! Three ways to store new 960 KiB chunks durably, then reads of the result.
//!
//! * `replicate`: a write to a three-replica chain, as today.
//! * `convert`: the same write, then conversion by the worker's code path.
//! * `direct`: fragments first, then a small descriptor on the same chain.
//!
//! Every replica and every fragment chain has its own chunk store and TCP
//! endpoint on loopback, but all share one disk and one machine. Storage has no
//! conditional updates yet, so this driver tracks versions itself. There is one
//! writer for each key, and the check would add no round trip. MB/s counts user
//! bytes. `disk_B` is what the kernel sent to the block device for this process,
//! divided by user bytes. Set EC_WRITE_DIR to choose the filesystem.

use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use bytes::Bytes;
use threefs_chunk::{ChunkEngine, EngineConfig};
use threefs_core::{
    ChainId, ChainVersion, ChannelId, ChannelSeqNum, ChunkId, ChunkVer, ClientId, FeatureFlags,
    NodeId, Result, StatusCode, ThreeFsError,
};
use threefs_ec::{
    Chains, Change, EcStore, EncodingArgs, Layout, MatrixKind, Row, Sealed, State, Versioned,
};
use threefs_net::{TcpMesh, TcpServer};
use threefs_storage::{Chain, LocalChain, Mutation, ReadRange, Replica, RequestId};

const VALUE: usize = 960 * 1024;
const VALUES: usize = 160;
const SOURCE: ChainId = ChainId(1);
const CLIENT: NodeId = NodeId(1000);

/// One replicated chain and one single-target chain per fragment.
struct Cluster {
    replicated: LocalChain,
    fragments: HashMap<ChainId, (Chain<TcpMesh>, TcpServer)>,
    /// Version of each key, and whether it holds a descriptor.
    known: Mutex<HashMap<(ChainId, ChunkId), (u32, bool)>>,
    down: Mutex<HashSet<ChainId>>,
}

impl Cluster {
    async fn open(root: &Path, encoding: EncodingArgs) -> Result<(Self, Layout)> {
        let total = encoding.data_fragments + encoding.parity_fragments;
        let ids: Vec<_> = (100..100 + total).map(ChainId).collect();
        let slot = (VALUE as u32 / encoding.data_fragments).next_power_of_two();
        let mut fragments = HashMap::new();
        for &id in &ids {
            let config = EngineConfig {
                slot_size: slot,
                groups: 4,
            };
            let dir = root.join(id.get().to_string());
            let engine = Arc::new(ChunkEngine::open_with_config(&dir, config)?);
            let epoch = ChainVersion(1);
            let replica = Arc::new(Replica::new(engine, id, epoch, true));
            let node = NodeId(id.get());
            let (transport, server) = TcpServer::pair(CLIENT, node, move |packet| {
                let replica = replica.clone();
                async move {
                    tokio::task::spawn_blocking(move || replica.handle(packet))
                        .await
                        .map_err(|_| ThreeFsError::new(StatusCode::Internal, "handler panicked"))?
                }
            })
            .await?;
            let mesh = TcpMesh::from_connections([transport])?;
            fragments.insert(id, (Chain::new(id, epoch, vec![node], mesh)?, server));
        }
        let cluster = Self {
            replicated: LocalChain::open(&root.join("replicated")).await?,
            fragments,
            known: Mutex::default(),
            down: Mutex::default(),
        };
        Ok((cluster, Layout::new(encoding, ids)?))
    }

    fn chain(&self, id: ChainId) -> Result<(&Chain<TcpMesh>, NodeId)> {
        if self.down.lock().unwrap().contains(&id) {
            return Err(ThreeFsError::new(StatusCode::Unavailable, "chain is down"));
        }
        Ok(match self.fragments.get(&id) {
            Some((chain, _)) => (chain, NodeId(id.get())),
            None => (self.replicated.chain(), NodeId(3)),
        })
    }

    fn known(&self, chain: ChainId, id: &ChunkId) -> (u32, bool) {
        let known = self.known.lock().unwrap();
        known.get(&(chain, id.clone())).copied().unwrap_or_default()
    }
}

impl Chains for &Cluster {
    fn available(&self, chain: ChainId) -> bool {
        self.chain(chain).is_ok()
    }

    async fn read(&self, chain: ChainId, id: &ChunkId, offset: u32, len: u32) -> Result<Versioned> {
        let (version, sealed) = self.known(chain, id);
        let (chain, node) = self.chain(chain)?;
        let state = if sealed {
            chain.read(node, id).await?.map(State::Sealed)
        } else {
            let len = len.min(VALUE as u32 - offset);
            let id = id.clone();
            let range = ReadRange { id, offset, len };
            let mut parts = chain.read_batch(node, &[range]).await?;
            parts.remove(0).map(State::Data)
        };
        Ok(Versioned {
            version: ChunkVer(version),
            state: state.unwrap_or(State::Absent),
        })
    }

    async fn update(
        &self,
        chain: ChainId,
        id: &ChunkId,
        expected: ChunkVer,
        change: Change,
    ) -> Result<ChunkVer> {
        if self.known(chain, id).0 != expected.get() {
            return Err(ThreeFsError::new(StatusCode::VersionMismatch, "moved on"));
        }
        let sealed = matches!(change, Change::Seal(_));
        let (target, _) = self.chain(chain)?;
        let skip = FeatureFlags::SKIP_DEDUPLICATION;
        let mut version = expected;
        let ops = match change {
            Change::Put(data) | Change::Seal(data) => {
                let write = Mutation::Write { offset: 0, data };
                // Without `Seal`, shrinking a value takes a second update.
                // It counts against `convert`, and is reported in the docs.
                if expected.get() > 0 && sealed {
                    vec![Mutation::Truncate(0), write]
                } else {
                    vec![write]
                }
            }
            Change::Remove => vec![Mutation::Remove],
        };
        for op in ops {
            version = target.update(id, request(), op, skip).await?;
        }
        let mut known = self.known.lock().unwrap();
        known.insert((chain, id.clone()), (version.get(), sealed));
        Ok(version)
    }

    async fn list(
        &self,
        _: ChainId,
        _: Option<&ChunkId>,
        _: u16,
    ) -> Result<(Vec<Row>, Option<ChunkId>)> {
        Err(ThreeFsError::unimplemented("listing in this driver"))
    }
}

fn request() -> RequestId {
    RequestId {
        client: ClientId(1),
        channel: ChannelId(1),
        sequence: ChannelSeqNum(1),
    }
}

fn key(index: usize) -> ChunkId {
    ChunkId::new((index as u32).to_be_bytes())
}

fn value(index: usize) -> Bytes {
    let mut state = 0x9e37_79b9_7f4a_7c15_u64 ^ index as u64;
    let mut bytes = vec![0; VALUE];
    for word in bytes.as_chunks_mut::<8>().0 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        *word = state.to_be_bytes();
    }
    bytes.into()
}

/// Bytes this process caused to be sent to storage so far.
fn written() -> u64 {
    let io = fs::read_to_string("/proc/self/io").unwrap_or_default();
    let line = io.lines().find_map(|l| l.strip_prefix("write_bytes: "));
    line.and_then(|n| n.parse().ok()).unwrap_or(0)
}

/// Run `work` for every index on `width` tasks. Returns sorted latencies in
/// microseconds and the wall time in seconds.
async fn drive<F, Fut>(count: usize, width: usize, work: F) -> Result<(Vec<u128>, f64)>
where
    F: Fn(usize) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<()>> + Send,
{
    let work = Arc::new(work);
    let start = Instant::now();
    let tasks: Vec<_> = (0..width)
        .map(|lane| {
            let work = work.clone();
            tokio::spawn(async move {
                let mut times = Vec::new();
                for index in (lane..count).step_by(width) {
                    let start = Instant::now();
                    work(index).await?;
                    times.push(start.elapsed().as_micros());
                }
                Ok::<_, ThreeFsError>(times)
            })
        })
        .collect();
    let mut times = Vec::new();
    for task in tasks {
        times.extend(task.await.expect("lane panicked")?);
    }
    times.sort_unstable();
    Ok((times, start.elapsed().as_secs_f64()))
}

fn report(case: &str, width: usize, bytes: usize, times: &[u128], wall: f64, disk: f64) {
    let at = |p: usize| times[(times.len() * p).div_ceil(100) - 1];
    println!(
        "{case},{width},{:.0},{},{},{disk:.2}",
        (times.len() * bytes) as f64 / wall / 1e6,
        at(50),
        at(99)
    );
}

async fn round(root: &Path, mode: &str, width: usize, encoding: EncodingArgs) -> Result<()> {
    let (cluster, layout) = Cluster::open(root, encoding).await?;
    let cluster: &'static Cluster = Box::leak(Box::new(cluster));
    let store: &'static EcStore<&Cluster> = Box::leak(Box::new(EcStore::new(cluster)));
    let layout: &'static Layout = Box::leak(Box::new(layout));
    let values: Arc<[Bytes]> = (0..VALUES).map(value).collect();
    let code = format!("{}+{}", encoding.data_fragments, encoding.parity_fragments);
    let before = written();
    let (direct, convert) = (mode == "direct", mode == "convert");
    let data = values.clone();
    let (times, wall) = drive(VALUES, width, move |i| {
        let data = data[i].clone();
        async move {
            let (id, new) = (key(i), ChunkVer(0));
            if direct {
                let write = store.write_striped(SOURCE, &id, new, &data, layout, i as u64);
                assert_eq!(write.await?, Sealed::Yes);
                return Ok(());
            }
            let put = Change::Put(data.clone());
            let version = store.chains().update(SOURCE, &id, new, put).await?;
            if convert {
                // The worker reads the key back before it encodes.
                let read = store.chains().read(SOURCE, &id, 0, u32::MAX).await?;
                let State::Data(data) = read.state else {
                    panic!("expected data")
                };
                let nonce = i as u64;
                let write = store.write_striped(SOURCE, &id, version, &data, layout, nonce);
                assert_eq!(write.await?, Sealed::Yes);
            }
            Ok(())
        }
    })
    .await?;
    let disk = (written() - before) as f64 / (VALUES * VALUE) as f64;
    report(
        &format!("write,{mode},{code}"),
        width,
        VALUE,
        &times,
        wall,
        disk,
    );
    if convert {
        return Ok(());
    }
    // Read everything once, so that every timed read finds a warm page cache.
    for i in 0..VALUES {
        store.read(SOURCE, &key(i)).await?;
    }
    let losses: &[usize] = if direct { &[0, 1, 2] } else { &[0] };
    for &lost in losses {
        let down = layout.chains[..lost].iter().copied().collect();
        *cluster.down.lock().unwrap() = down;
        for len in [VALUE, 4096] {
            let count = if len == VALUE { VALUES } else { VALUES * 16 };
            let data = values.clone();
            let (times, wall) = drive(count, width, move |i| {
                let expected = data[i % VALUES].clone();
                async move {
                    let offset = i * 7919 * 64 % (VALUE - len + 1);
                    let id = key(i % VALUES);
                    let read = store.read_range(SOURCE, &id, offset as u32, len as u32);
                    assert!(read.await?.data.unwrap() == expected[offset..offset + len]);
                    Ok(())
                }
            })
            .await?;
            let case = format!("read{}_lost{lost},{mode},{code}", len / 1024);
            report(&case, width, len, &times, wall, 0.0);
        }
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let rounds = std::env::args()
        .nth(1)
        .map_or(Ok(3), |n| n.parse::<usize>())
        .map_err(|_| ThreeFsError::new(StatusCode::InvalidArgument, "usage: ec_write [rounds]"))?;
    let base = std::env::var_os("EC_WRITE_DIR").map_or_else(
        || Path::new(env!("CARGO_MANIFEST_DIR")).join("../../artifacts"),
        std::path::PathBuf::from,
    );
    fs::create_dir_all(&base)?;
    let root = base.join(format!("ec-write-{}", std::process::id()));
    println!("op,mode,code,width,MB_s,p50_us,p99_us,disk_B");
    for _ in 0..rounds {
        for (k, m) in [(4, 2), (8, 3)] {
            let encoding = EncodingArgs {
                matrix: MatrixKind::Cauchy,
                data_fragments: k,
                parity_fragments: m,
            };
            for width in [1, 8] {
                for mode in ["replicate", "convert", "direct"] {
                    fs::create_dir(&root)?;
                    let result = round(&root, mode, width, encoding).await;
                    fs::remove_dir_all(&root)?;
                    result?;
                }
            }
        }
    }
    Ok(())
}
