//! Metadata reads per second if only the primary answers, or backups as well.
//!
//! `meta_reads DIR COPIES CLIENTS MILLIS ROUNDS [WRITERS]`
//!
//! Every server runs on one processor of its own, and all clients share the
//! rest. Clients use TCP and wait for each reply. WRITERS more clients create
//! files at the same time, on the primary.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use threefs_core::{ChainTableId, ChainTableVersion, ClientId, Gid, NodeId, Result, Uid};
use threefs_meta::{
    Arbiter, FixedChains, LocalArbiter, MetaServer, MetaStore, NoStorage, Replica, ReplicaNetwork,
    ReplicaOptions, StoreOptions, SystemClock, TcpPeers,
};
use threefs_net::Security;
use threefs_proto::services::{
    Access, Caller, CreateFile, Layout, ListDirectory, MakeDirectory, PathAt, RpcRequest, StatPath,
};
use tokio::runtime::{Builder, Runtime};

const DIRECTORIES: u64 = 64;
const FILES: u64 = 100;

/// Only Linux can pin a thread. Elsewhere the servers share all processors.
fn pin(processors: std::ops::Range<usize>) {
    #[cfg(target_os = "linux")]
    {
        let mut set = rustix::thread::CpuSet::new();
        processors.for_each(|at| set.set(at));
        rustix::thread::sched_setaffinity(None, &set).unwrap();
    }
    #[cfg(not(target_os = "linux"))]
    let _ = processors;
}

fn pinned(processors: std::ops::Range<usize>, threads: usize) -> Runtime {
    Builder::new_multi_thread()
        .worker_threads(threads)
        .on_thread_start(move || pin(processors.clone()))
        .enable_all()
        .build()
        .unwrap()
}

fn caller(request: u64) -> Caller {
    Caller {
        uid: Uid(0),
        gid: Gid(0),
        groups: vec![],
        client: ClientId(1),
        request: request.into(),
    }
}

async fn ask<R: RpcRequest>(peers: &TcpPeers, node: NodeId, request: &R) -> Result<R::Response> {
    let reply = peers.call(node, request.encode_request(1)?).await?;
    R::decode_response(1, &reply)
}

fn create(serial: u64, path: String) -> CreateFile {
    CreateFile {
        caller: caller(serial),
        path: PathAt::root(path),
        mode: 0o644,
        access: Access::Read,
        truncate: false,
        exclusive: true,
        session: None,
        layout: None,
    }
}

struct Site {
    addresses: HashMap<NodeId, SocketAddr>,
    servers: Vec<(Runtime, MetaServer)>,
    arbiter: LocalArbiter,
}

fn start(root: &Path, copies: usize) -> Site {
    let nodes: Vec<_> = (1..=copies as u32).map(NodeId).collect();
    let held: Vec<_> = nodes
        .iter()
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .collect();
    let addresses: HashMap<_, _> = nodes
        .iter()
        .copied()
        .zip(held.iter().map(|listener| listener.local_addr().unwrap()))
        .collect();
    drop(held);
    let arbiter = LocalArbiter::new(nodes[0]);
    let servers = nodes.iter().enumerate().map(|(at, &node)| {
        let runtime = pinned(at..at + 1, 1);
        let options = ReplicaOptions::new(node, nodes.clone(), 1);
        let peers = TcpPeers::new(node, addresses.clone());
        let (root, addr) = (root.join(node.0.to_string()), addresses[&node]);
        let arbiter = arbiter.clone();
        let server = runtime.spawn(async move {
            let replica = Replica::start(&root, arbiter, peers, options).await?;
            let open = |kv| {
                let table = ChainTableId(1);
                let chains = FixedChains {
                    table,
                    version: ChainTableVersion(1),
                    chains: 16,
                };
                let layout = Layout::template(table, 4096, 1);
                let options = StoreOptions::default();
                MetaStore::open(kv, NoStorage, chains, SystemClock, layout, options)
            };
            let security = Security::trusted_network();
            let interval = Duration::from_secs(60);
            MetaServer::start_replica(addr, &security, replica, open, interval).await
        });
        let server = runtime.block_on(server).unwrap().unwrap();
        (runtime, server)
    });
    Site {
        servers: servers.collect(),
        addresses,
        arbiter,
    }
}

async fn fill(site: &Site) {
    while site.arbiter.view().await.unwrap().members.len() < site.addresses.len() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let peers = Arc::new(TcpPeers::new(NodeId(99), site.addresses.clone()));
    let mut tasks = tokio::task::JoinSet::new();
    for directory in 0..DIRECTORIES {
        let peers = Arc::clone(&peers);
        tasks.spawn(async move {
            let request = MakeDirectory {
                caller: caller(1 + directory),
                path: PathAt::root(format!("/d{directory}")),
                mode: 0o755,
                recursive: false,
                layout: None,
                blobs: false,
            };
            while ask(&peers, NodeId(1), &request).await.is_err() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            for file in 0..FILES {
                let serial = 1000 + directory * FILES + file;
                let request = create(serial, format!("/d{directory}/f{file}"));
                ask(&peers, NodeId(1), &request).await.unwrap();
            }
        });
    }
    tasks.join_all().await;
}

/// Reads per second, and the median and 99th percentile in microseconds.
async fn measure(
    site: &Site,
    list: bool,
    servers: u32,
    clients: u64,
    writers: u64,
    time: Duration,
) -> (f64, u64, u64) {
    static SERIAL: AtomicU64 = AtomicU64::new(1 << 32);
    // One connection for eight clients.
    let connections: Vec<_> = (0..(clients + writers).div_ceil(8))
        .map(|_| Arc::new(TcpPeers::new(NodeId(99), site.addresses.clone())))
        .collect();
    let end = Instant::now() + time;
    let mut tasks = tokio::task::JoinSet::new();
    for writer in 0..writers {
        let peers = Arc::clone(&connections[((clients + writer) / 8) as usize]);
        tasks.spawn(async move {
            while Instant::now() < end {
                let serial = SERIAL.fetch_add(1, Ordering::Relaxed);
                let request = create(serial, format!("/d{}/w{serial}", writer % DIRECTORIES));
                ask(&peers, NodeId(1), &request).await.unwrap();
            }
            Vec::new()
        });
    }
    for client in 0..clients {
        let peers = Arc::clone(&connections[(client / 8) as usize]);
        tasks.spawn(async move {
            let node = NodeId(1 + client as u32 % servers);
            let mut state = client;
            let mut taken = Vec::new();
            while Instant::now() < end {
                state = state
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1);
                let (directory, file) = ((state >> 33) % DIRECTORIES, (state >> 45) % FILES);
                let from = Instant::now();
                if list {
                    let request = ListDirectory {
                        caller: caller(0),
                        path: PathAt::root(format!("/d{directory}")),
                        after: Bytes::new(),
                        limit: 100,
                        attributes: true,
                    };
                    let page = ask(&peers, node, &request).await.unwrap();
                    assert_eq!(page.entries.len(), 100);
                } else {
                    let request = StatPath {
                        caller: caller(0),
                        path: PathAt::root(format!("/d{directory}/f{file}")),
                        follow: false,
                    };
                    ask(&peers, node, &request).await.unwrap();
                }
                taken.push(from.elapsed().as_micros() as u64);
            }
            taken
        });
    }
    let mut taken: Vec<_> = tasks.join_all().await.into_iter().flatten().collect();
    taken.sort_unstable();
    let rate = taken.len() as f64 / time.as_secs_f64();
    let at = |part: usize| taken[(taken.len() - 1) * part / 100];
    (rate, at(50), at(99))
}

fn main() {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let number = |at: usize| args.get(at).map_or(0, |arg| arg.parse::<u64>().unwrap());
    let root = Path::new(&args[0]).join(format!("meta-reads-{}", std::process::id()));
    let (copies, clients, rounds) = (number(1) as usize, number(2), number(4));
    let (time, writers) = (Duration::from_millis(number(3)), number(5));
    let site = start(&root, copies);
    let processors = std::thread::available_parallelism().unwrap().get();
    let runtime = pinned(copies..processors, processors - copies);
    runtime.block_on(async {
        fill(&site).await;
        for (name, list) in [("stat", false), ("readdir_100", true)] {
            for servers in 1..=copies as u32 {
                measure(&site, list, servers, clients, 0, time / 4).await;
            }
            for round in 1..=rounds {
                for servers in 1..=copies as u32 {
                    let (rate, median, tail) =
                        measure(&site, list, servers, clients, writers, time).await;
                    println!(
                        "{name} servers={servers} round={round} ops={rate:.0} p50={median}us p99={tail}us"
                    );
                }
            }
        }
    });
    for (runtime, server) in site.servers {
        drop(server);
        runtime.shutdown_timeout(Duration::from_secs(1));
    }
    std::fs::remove_dir_all(root).unwrap();
}
