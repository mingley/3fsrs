//! Metadata operations per second and latency, for several partition counts.
//!
//! `meta_load memory|DIR PARTITIONS[,..] CLIENTS[,..] MILLIS ROUNDS [COPIES]`
//!
//! Every client is a task that waits for each reply. The calls go straight to
//! the store, without a network. With DIR every change is durable before its
//! reply. Rounds alternate between the partition counts, in fresh stores. With
//! COPIES, that many replicas on this host confirm every change over loopback
//! TCP. They share its disk and processors.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use threefs_core::{ChainTableId, ChainTableVersion, ClientId, Gid, NodeId, Result, Uid};
use threefs_meta::{
    Arbiter, FixedChains, LocalArbiter, LogOptions, MetaStore, NoStorage, PartitionedKv, Replica,
    ReplicaOptions, StoreOptions, SystemClock, TcpPeers,
};
use threefs_net::TcpServer;
use threefs_proto::services::{
    Access, Caller, CreateFile, Layout, ListDirectory, MakeDirectory, MetaService, PathAt,
    RenameEntry, RenameKind, StatPath,
};

type Store = MetaStore<PartitionedKv, NoStorage>;

const FILES: u64 = 1000;
const LISTED: usize = 100;

#[derive(Clone, Copy)]
enum Phase {
    /// Exclusive creation in the client's own directory.
    Create,
    /// Exclusive creation in one directory for all clients.
    CreateShared,
    Stat,
    /// 100 names with their attributes.
    List,
    /// Move a file between two directories, back and forth.
    Rename,
}

const PHASES: [(&str, Phase); 5] = [
    ("create", Phase::Create),
    ("create_shared", Phase::CreateShared),
    ("stat", Phase::Stat),
    ("readdir_100", Phase::List),
    ("rename", Phase::Rename),
];

fn caller(client: usize) -> Caller {
    Caller {
        uid: Uid(0),
        gid: Gid(0),
        groups: vec![],
        client: ClientId(client as u128 + 1),
        request: 0,
    }
}

async fn make(store: &Store, path: String) -> Result<()> {
    let request = MakeDirectory {
        caller: caller(0),
        path: PathAt::root(path),
        mode: 0o755,
        recursive: false,
        layout: None,
        blobs: false,
    };
    store.make_directory(request).await.map(|_| ())
}

async fn create(store: &Store, client: usize, path: String) -> Result<()> {
    let request = CreateFile {
        caller: caller(client),
        path: PathAt::root(path),
        mode: 0o644,
        access: Access::Read,
        exclusive: true,
        truncate: false,
        layout: None,
        session: None,
    };
    store.create_file(request).await.map(|_| ())
}

async fn operation(store: &Store, phase: Phase, client: usize, number: u64) -> Result<()> {
    match phase {
        Phase::Create => create(store, client, format!("/own{client}/new{number}")).await,
        Phase::CreateShared => create(store, client, format!("/shared/{client}-{number}")).await,
        Phase::Stat => {
            let file = number.wrapping_mul(7919) % FILES;
            let request = StatPath {
                caller: caller(client),
                path: PathAt::root(format!("/data{client}/f{file:04}")),
                follow: true,
            };
            store.stat_path(request).await.map(|_| ())
        }
        Phase::List => {
            let start = number.wrapping_mul(7919) % (FILES - LISTED as u64);
            let request = ListDirectory {
                caller: caller(client),
                path: PathAt::root(format!("/data{client}")),
                after: Bytes::from(format!("f{start:04}")),
                limit: LISTED as u32,
                attributes: true,
            };
            let page = store.list_directory(request).await?;
            assert_eq!(page.entries.len(), LISTED);
            Ok(())
        }
        Phase::Rename => {
            let sides = [format!("/left{client}/f"), format!("/right{client}/f")];
            let [from, to] = if number.is_multiple_of(2) {
                sides
            } else {
                let [left, right] = sides;
                [right, left]
            };
            let request = RenameEntry {
                caller: caller(client),
                from: PathAt::root(from),
                to: PathAt::root(to),
                kind: RenameKind::NoReplace,
                expected: None,
            };
            store.rename_entry(request).await.map(|_| ())
        }
    }
}

/// Fill one directory tree per client.
async fn prepare(store: &Store, clients: usize) -> Result<()> {
    make(store, "/shared".into()).await?;
    let mut tasks = Vec::new();
    for client in 0..clients {
        let store = store.clone();
        tasks.push(tokio::spawn(async move {
            for name in ["own", "data", "left", "right"] {
                make(&store, format!("/{name}{client}")).await?;
            }
            create(&store, client, format!("/left{client}/f")).await?;
            for file in 0..FILES {
                create(&store, client, format!("/data{client}/f{file:04}")).await?;
            }
            Ok::<_, threefs_core::ThreeFsError>(())
        }));
    }
    for task in tasks {
        task.await.expect("client task")?;
    }
    Ok(())
}

/// Latencies in nanoseconds, sorted, and the time that the calls took.
async fn run(
    store: &Store,
    phase: Phase,
    clients: usize,
    time: Duration,
) -> Result<(Vec<u64>, Duration)> {
    let start = Instant::now();
    let mut tasks = Vec::new();
    for client in 0..clients {
        let store = store.clone();
        tasks.push(tokio::spawn(async move {
            let mut taken = Vec::new();
            let mut number = 0_u64;
            // Stop a rename after its way back.
            while start.elapsed() < time || !number.is_multiple_of(2) {
                let begin = Instant::now();
                operation(&store, phase, client, number).await?;
                taken.push(begin.elapsed().as_nanos() as u64);
                number += 1;
                if number.is_multiple_of(64) {
                    tokio::task::yield_now().await;
                }
            }
            Ok::<_, threefs_core::ThreeFsError>(taken)
        }));
    }
    let mut all = Vec::new();
    for task in tasks {
        all.extend(task.await.expect("client task")?);
    }
    let elapsed = start.elapsed();
    all.sort_unstable();
    Ok((all, elapsed))
}

type Member = (Arc<Replica<LocalArbiter, TcpPeers>>, TcpServer);

/// Start replicas and wait until all of them have to confirm commits.
async fn replicate(
    root: &Path,
    copies: u32,
    partitions: usize,
) -> Result<(Vec<Member>, PartitionedKv)> {
    let nodes: Vec<NodeId> = (1..=copies).map(NodeId).collect();
    let mut held = Vec::new();
    for _ in &nodes {
        held.push(std::net::TcpListener::bind("127.0.0.1:0")?);
    }
    let mut addresses = HashMap::new();
    for (node, listener) in nodes.iter().zip(&held) {
        addresses.insert(*node, listener.local_addr()?);
    }
    drop(held);
    let arbiter = LocalArbiter::new(nodes[0]);
    let mut group = Vec::new();
    for &node in &nodes {
        let mut options = ReplicaOptions::new(node, nodes.clone(), 1);
        options.partitions = partitions;
        let peers = TcpPeers::new(node, addresses.clone());
        let path = root.join(node.get().to_string());
        let replica = Arc::new(Replica::start(&path, arbiter.clone(), peers, options).await?);
        let server = {
            let replica = Arc::clone(&replica);
            TcpServer::bind(addresses[&node], move |packet| replica.handle(packet)).await?
        };
        group.push((replica, server));
    }
    while arbiter.view().await?.members.len() < nodes.len() {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let kv = group[0].0.leading().borrow().clone().expect("primary");
    Ok((group, kv))
}

fn numbers(list: &str) -> Vec<usize> {
    list.split(',')
        .map(|n| n.parse().expect("a number"))
        .collect()
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [place, partitions, clients, millis, rounds, copies @ ..] = &args[..] else {
        eprintln!(
            "usage: meta_load memory|DIR PARTITIONS[,..] CLIENTS[,..] MILLIS ROUNDS [COPIES]"
        );
        std::process::exit(2);
    };
    let copies: Option<u32> = copies.first().map(|copies| copies.parse().expect("COPIES"));
    let time = Duration::from_millis(millis.parse().expect("MILLIS"));
    println!("round,partitions,clients,operation,ops_s,p50_us,p99_us,conflicts");
    for round in 0..rounds.parse().expect("ROUNDS") {
        for &clients in &numbers(clients) {
            let mut order = numbers(partitions);
            if round % 2 == 1 {
                order.reverse();
            }
            for partitions in order {
                let root = Path::new(place).join(format!("meta-load-{}", std::process::id()));
                let mut group = Vec::new();
                let kv = if let Some(copies) = copies {
                    let kv;
                    (group, kv) = replicate(&root, copies, partitions).await?;
                    kv
                } else if place == "memory" {
                    PartitionedKv::in_memory(partitions)?
                } else {
                    PartitionedKv::open(&root, partitions, LogOptions::default())?
                };
                let chains = FixedChains {
                    table: ChainTableId(1),
                    version: ChainTableVersion(1),
                    chains: 64,
                };
                let layout = Layout::template(chains.table, 512 << 10, 16);
                let options = StoreOptions::default();
                let store =
                    MetaStore::open(kv, NoStorage, chains, SystemClock, layout, options).await?;
                prepare(&store, clients).await?;
                for (name, phase) in PHASES {
                    let before = store.conflicts();
                    let (all, elapsed) = run(&store, phase, clients, time).await?;
                    let at = |share: f64| all[((all.len() - 1) as f64 * share) as usize] / 100;
                    println!(
                        "{round},{partitions},{clients},{name},{:.0},{:.1},{:.1},{}",
                        all.len() as f64 / elapsed.as_secs_f64(),
                        at(0.5) as f64 / 10.0,
                        at(0.99) as f64 / 10.0,
                        store.conflicts() - before,
                    );
                }
                drop(store);
                drop(group);
                if place != "memory" {
                    std::fs::remove_dir_all(&root)?;
                }
            }
        }
    }
    Ok(())
}
