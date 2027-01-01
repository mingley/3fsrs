//! Builds of neighbouring protocol numbers in one cluster. Servers of this
//! build act like the older one here, as far as it concerns others: they
//! announce its number, and neither send nor accept anything newer.

mod cluster;

use std::collections::BTreeMap;
use std::fs;
use std::net::{SocketAddr, TcpListener};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use cluster::{CHAIN, CLUSTER, Cluster, call, config, scratch, tag};
use threefs_chunk::{ChunkEngine, EngineConfig};
use threefs_core::{ChainVersion, ChunkId, NodeId, Result, StatusCode, TargetId, ThreeFsError};
use threefs_mgmtd::consensus::{FileDisk, Identity, Member, Timing};
use threefs_mgmtd::{
    Command, ManagerClient, ManagerServer, Replica, ReplicaConfig, ServerOptions, SteadyClock,
    initial_snapshot,
};
use threefs_net::Security;
use threefs_proto::protocol::{CURRENT, OLDEST};
use threefs_proto::services::{ChainEpoch, ChunkRange, ReadChunks, UpdateTag, WriteChunk};
use threefs_storage::{
    ClientConfig, ManagedMembership, RouteSource, StorageClient, StorageServer, format_target,
};
use tokio::time::{Instant, sleep};

/// Large enough for small writes to travel as patches.
const SIZE: usize = 300_000;
const LAYOUT: EngineConfig = EngineConfig {
    max_chunk: 1 << 20,
    regions: 40,
};
const BUDGET: Duration = Duration::from_secs(60);

fn speaking(number: u8) -> Security {
    Security::trusted_network().speaking(number)
}

fn change(at: ChainEpoch, tag: UpdateTag, key: &str, offset: usize, data: Bytes) -> WriteChunk {
    WriteChunk {
        at,
        chunk: ChunkId::new(key),
        tag,
        flags: 0,
        offset: offset as u32,
        data,
    }
}

async fn read(address: SocketAddr, at: ChainEpoch, key: &str) -> Result<Option<Bytes>> {
    let range = ChunkRange {
        chunk: ChunkId::new(key),
        offset: 0,
        len: SIZE as u32,
    };
    let ranges = vec![range];
    let mut read = call(address, &ReadChunks { at, ranges }).await?;
    Ok(read.values.remove(0))
}

/// Whether the disk of a closed server holds the chunk in layers, which only a
/// patch leaves behind.
fn is_patched(path: &Path, key: &str) -> bool {
    let engine = ChunkEngine::open_with_config(path, LAYOUT).unwrap();
    let chunk = engine.get(&ChunkId::new(key)).unwrap();
    chunk.read().unwrap();
    chunk.layers() > 0
}

/// Each pair of neighbours uses what both know, in any order of builds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn chains_replicate_through_any_mix_of_builds() -> Result<()> {
    assert_eq!((OLDEST, CURRENT), (1, 3), "extend this test");
    for mix in 0..27 {
        let numbers = [1, 3, 9].map(|unit| 1 + (mix / unit % 3) as u8);
        let mut c = Cluster::with_layout(&format!("mix-{mix}"), 3, LAYOUT).await?;
        // Each one misses a write and finds two that it knows already.
        let missed = |turn: usize| format!("missed-{turn}");
        c.write(1, &missed(0), 1, "before").await?;
        for (node, number) in (1..).zip(numbers) {
            c.servers.remove(&node).unwrap().shutdown().await?;
            c.expire().await;
            c.settle().await;
            let head = c.serving()[0];
            c.write(head, &missed(node as usize), 1, "absent").await?;
            let mut config = config(&c.root, node, false);
            config.security = speaking(number);
            c.start_with(config).await?;
            c.settle().await;
        }
        c.check(&missed(0), Some("before")).await;
        for node in 1..=3 {
            c.check(&missed(node), Some("absent")).await;
        }
        // The head comes last, as each one rejoined behind the others.
        let order = c.serving();
        assert_eq!(order.len(), 3, "{numbers:?}");
        let head = c.servers[&order[0]].addresses().0;
        let keys: Vec<String> = (0..8).map(|n| format!("k{n}")).collect();
        let mut model = vec![vec![1; SIZE]; keys.len()];
        for (client, key) in (1..).zip(&keys) {
            let whole = vec![1; SIZE].into();
            call(head, &change(c.at(), tag(client, 1), key, 0, whole)).await?;
        }
        // One at a time the images and patches travel ahead, and together not.
        for sequence in 2..5 {
            let mut writes = tokio::task::JoinSet::new();
            for (n, key) in keys.iter().enumerate() {
                let (offset, new) = (sequence as usize * 50_000 + n, vec![sequence as u8; 3000]);
                model[n][offset..offset + new.len()].copy_from_slice(&new);
                let write = change(
                    c.at(),
                    tag(n as u128 + 1, sequence),
                    key,
                    offset,
                    new.into(),
                );
                if sequence == 2 {
                    call(head, &write).await?;
                } else {
                    writes.spawn(async move { call(head, &write).await });
                }
            }
            while let Some(write) = writes.join_next().await {
                write.unwrap()?;
            }
        }
        for node in &order {
            for (key, expected) in keys.iter().zip(&model) {
                let address = c.servers[node].addresses().0;
                let found = read(address, c.at(), key).await?;
                assert!(found.as_deref() == Some(&expected[..]), "{numbers:?} {key}");
            }
        }
        for server in std::mem::take(&mut c.servers).into_values() {
            server.shutdown().await?;
        }
        let number = |place: usize| numbers[order[place] as usize - 1];
        // The head applies every change to its own disk, whatever it speaks.
        let mut expected = [true, false, false];
        expected[1] = number(0).min(number(1)) >= 2;
        expected[2] = expected[1] && number(1).min(number(2)) >= 2;
        let found = [0, 1, 2].map(|place| {
            let path = c.path(order[place]);
            keys.iter().filter(|key| is_patched(&path, key)).count()
        });
        for (place, expected) in expected.into_iter().enumerate() {
            assert_eq!(
                found[place] > 0,
                expected,
                "{numbers:?} {order:?} {found:?}"
            );
        }
    }
    Ok(())
}

async fn eventually<T, F: Future<Output = Result<T>>>(
    what: &str,
    mut work: impl FnMut() -> F,
) -> T {
    let deadline = Instant::now() + BUDGET;
    loop {
        match work().await {
            Ok(value) => return value,
            Err(error) if Instant::now() >= deadline => panic!("{what}: {error}"),
            Err(_) => sleep(Duration::from_millis(10)).await,
        }
    }
}

fn not_yet(reason: &str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::Unavailable, reason)
}

/// Three managers and three storage servers, in real time.
struct Site {
    root: PathBuf,
    /// For managers 1 to 3, then two for each storage server.
    ports: Vec<SocketAddr>,
    managers: BTreeMap<u32, ManagerServer>,
    servers: BTreeMap<u32, StorageServer<ManagedMembership>>,
}

impl Drop for Site {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

impl Site {
    fn manager_dir(&self, node: u32) -> PathBuf {
        self.root.join(format!("manager-{node}"))
    }

    fn client(&self, number: u8) -> Arc<ManagerClient> {
        let managers = self.ports[..3].iter().map(ToString::to_string).collect();
        let client = ManagerClient::new(NodeId(900), CLUSTER, managers).unwrap();
        Arc::new(client.with_security(speaking(number)))
    }

    async fn start_manager(&mut self, node: u32, number: u8) {
        let config = ReplicaConfig {
            timing: Timing {
                heartbeat_micros: 50_000,
                election_micros: 400_000,
            },
            node_timeout_micros: 2_000_000,
            ..ReplicaConfig::default()
        };
        let listen = self.ports[node as usize - 1];
        let dir = self.manager_dir(node);
        let server = eventually("manager does not start", async || {
            let replica = Replica::open(&dir, config, SteadyClock::default())?;
            let options = ServerOptions {
                security: speaking(number),
                ..ServerOptions::default()
            };
            ManagerServer::start(replica, listen, options).await
        });
        let server = server.await;
        self.managers.insert(node, server);
    }

    async fn start_server(&mut self, node: u32, number: u8) {
        let mut config = config(&self.root, node, true);
        config.client = self.ports[node as usize * 2 + 1];
        config.peer = self.ports[node as usize * 2 + 2];
        config.security = speaking(number);
        let server = eventually("storage server does not start", async || {
            let membership = Arc::new(ManagedMembership::new(self.client(number)));
            StorageServer::start(config.clone(), membership, Arc::new(SteadyClock::default())).await
        });
        let server = server.await;
        self.servers.insert(node, server);
    }

    /// Until all three serve.
    async fn recover(&self) {
        let routes = ManagedMembership::new(self.client(CURRENT));
        eventually("chain stays incomplete", async || {
            let snapshot = routes.snapshot().await?;
            let route = snapshot.chains.get(&CHAIN);
            match route.map(|route| route.serving().count()) {
                Some(3) => Ok(()),
                _ => Err(not_yet("some do not serve")),
            }
        })
        .await;
    }

    async fn new(number: u8) -> Result<Self> {
        let probes: Vec<_> = (0..9)
            .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let mut site = Self {
            root: scratch("rolling"),
            ports: probes.iter().map(|p| p.local_addr().unwrap()).collect(),
            managers: BTreeMap::new(),
            servers: BTreeMap::new(),
        };
        drop(probes);
        let member = |node: u32| Member {
            addr: site.ports[node as usize - 1].to_string(),
            voter: true,
        };
        let members: BTreeMap<_, _> = (1..=3).map(|node| (NodeId(node), member(node))).collect();
        for node in 1..=3 {
            let identity = Identity {
                cluster: CLUSTER,
                node: NodeId(node),
            };
            let state = initial_snapshot(members.clone())?;
            FileDisk::format(&site.manager_dir(node), identity, state)?;
            site.start_manager(node, number).await;
        }
        for node in 1..=3 {
            let path = site.root.join(node.to_string());
            format_target(&path, CLUSTER, TargetId(node.into()), LAYOUT)?;
            site.start_server(node, number).await;
        }
        let create = Command::SetChain {
            id: CHAIN,
            targets: (1..=3).map(TargetId).collect(),
        };
        site.client(number).apply(&create, BUDGET).await?;
        site.recover().await;
        Ok(site)
    }
}

/// Writes its own chunk until told to stop. Returns what it must contain.
async fn keep_writing(
    client: Arc<ManagerClient>,
    number: u8,
    stop: Arc<AtomicBool>,
    done: Arc<AtomicU64>,
) -> Result<Vec<u8>> {
    let config = ClientConfig {
        security: speaking(number),
        ..ClientConfig::default()
    };
    let storage = StorageClient::new(Arc::new(ManagedMembership::new(client)), config)?;
    let at = ChainEpoch {
        chain: CHAIN,
        version: ChainVersion(0),
    };
    let key = format!("writer-{number}");
    let mut model = vec![0; SIZE];
    let whole = model.clone().into();
    let first = change(at.clone(), storage.lane()?.tag(), &key, 0, whole);
    storage.call(first, BUDGET).await?;
    let mut round = 0;
    while !stop.load(Ordering::SeqCst) {
        round += 1;
        let new = vec![round as u8; 2000];
        let offset = round * 7919 % (SIZE - new.len());
        model[offset..offset + new.len()].copy_from_slice(&new);
        let write = change(at.clone(), storage.lane()?.tag(), &key, offset, new.into());
        storage.call(write, BUDGET).await?;
        let range = ChunkRange {
            chunk: ChunkId::new(key.as_str()),
            offset: 0,
            len: SIZE as u32,
        };
        let read = ReadChunks {
            at: at.clone(),
            ranges: vec![range],
        };
        let found = storage.call(read, BUDGET).await?.values.remove(0);
        assert!(found.as_deref() == Some(&model[..]), "round {round}");
        done.fetch_add(1, Ordering::SeqCst);
        sleep(Duration::from_millis(5)).await;
    }
    Ok(model)
}

/// An upgrade of all servers and back, one at a time, with clients of both
/// builds that keep writing. Some servers crash instead of handing over.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cluster_upgrades_and_downgrades_while_clients_work() -> Result<()> {
    let mut site = Site::new(OLDEST).await?;
    let stop = Arc::new(AtomicBool::new(false));
    let writers = [OLDEST, CURRENT].map(|number| {
        let done = Arc::new(AtomicU64::new(0));
        let work = keep_writing(
            site.client(number),
            number,
            Arc::clone(&stop),
            Arc::clone(&done),
        );
        (number, done, tokio::spawn(work))
    });
    let progress = async || {
        for (number, done, _) in &writers {
            let goal = done.load(Ordering::SeqCst) + 3;
            eventually("a client makes no progress", async || {
                match done.load(Ordering::SeqCst) >= goal {
                    true => Ok(()),
                    false => Err(not_yet(&format!("client {number}"))),
                }
            })
            .await;
        }
    };
    progress().await;
    for number in [CURRENT, OLDEST] {
        for node in 1..=3 {
            drop(site.managers.remove(&node));
            site.start_manager(node, number).await;
            progress().await;
        }
        for node in 1..=3 {
            let server = site.servers.remove(&node).unwrap();
            if node == 2 {
                drop(server);
            } else {
                server.shutdown().await?;
            }
            progress().await;
            site.start_server(node, number).await;
            site.recover().await;
            progress().await;
        }
    }
    stop.store(true, Ordering::SeqCst);
    let routes = ManagedMembership::new(site.client(CURRENT));
    for (number, _, writer) in writers {
        let model = writer.await.unwrap()?;
        let snapshot = routes.snapshot().await?;
        let route = &snapshot.chains[&CHAIN];
        let at = ChainEpoch {
            chain: CHAIN,
            version: route.version,
        };
        let mut copies = 0;
        for member in route.serving() {
            let found = read(member.client, at.clone(), &format!("writer-{number}")).await?;
            assert!(found.as_deref() == Some(&model[..]), "at {}", member.node);
            copies += 1;
        }
        assert_eq!(copies, 3);
    }
    Ok(())
}
