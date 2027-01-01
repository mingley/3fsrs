//! Several storage servers on loopback with one management authority and one
//! simulated clock. Tests decide when heartbeats happen and when time passes.
#![allow(dead_code)] // each test binary uses a part of this

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use threefs_chunk::EngineConfig;
use threefs_core::{
    ChainId, ChainVersion, ChannelId, ChannelSeqNum, ChunkId, ClientId, LocalTargetState, NodeId,
    PublicTargetState, Result, RoutingInfoVersion, StatusCode, TargetId, ThreeFsError,
};
use threefs_mgmtd::{Authority, Command, Complaints, MemoryStore};
use threefs_net::{Clock, ServerLimits, TcpTransport, Transport};
use threefs_proto::services::{
    ChainEpoch, ChunkChange, ChunkGuard, ChunkRange, ReadChunks, ReplaceChunk, RpcRequest,
    Unreachable, UpdateTag, WriteChunk,
};
use threefs_storage::{
    ChainRoute, Claim, Grant, Member, Membership, Registration, RouteSource, Snapshot,
    StorageConfig, StorageServer, TargetPath, format_target,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

pub const CLUSTER: u64 = 7;
pub const CHAIN: ChainId = ChainId(1);
pub const LEASE: u64 = 1_000_000;
/// The authority waits this much longer, in case clocks drift apart.
pub const MARGIN: u64 = 100_000;
pub const LAYOUT: EngineConfig = EngineConfig {
    max_chunk: 4096,
    regions: 9,
};

/// Milliseconds of real time. Tests in which servers hang wait less.
pub static PEER_TIMEOUT: AtomicU64 = AtomicU64::new(10_000);
/// Milliseconds of simulated time.
pub static DISK_TIMEOUT: AtomicU64 = AtomicU64::new(20_000);

#[derive(Clone, Default)]
pub struct ManualClock(Arc<AtomicU64>);

impl ManualClock {
    pub fn pass(&self, micros: u64) {
        self.0.fetch_add(micros, Ordering::SeqCst);
    }
}

impl Clock for ManualClock {
    fn now_micros(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }
}

#[derive(Default)]
struct Extra {
    addresses: BTreeMap<NodeId, (SocketAddr, SocketAddr)>,
    /// Counted into the routing version, since the authority has no addresses.
    moves: u64,
    disks: BTreeMap<TargetId, Claim>,
    isolated: BTreeSet<NodeId>,
}

/// [`Membership`] on top of the management authority in the same process.
/// It adds what the authority does not keep: addresses, disk identities and
/// the newest chain version that each disk has reported.
pub struct Manager {
    authority: Authority,
    primary: threefs_mgmtd::Lease,
    lease: u64,
    extra: Mutex<Extra>,
    complaints: Complaints,
    clock: Arc<dyn Clock + Send + Sync>,
}

fn stale(reason: &str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::VersionMismatch, reason)
}

impl Manager {
    pub fn new(clock: impl Clock + Clone + Send + Sync + 'static, lease: u64) -> Self {
        let authority = Authority::new(MemoryStore::default(), clock.clone()).unwrap();
        let primary = authority.acquire(NodeId(1000), u64::MAX / 2).unwrap();
        Self {
            authority,
            primary,
            lease,
            extra: Mutex::default(),
            complaints: Complaints::new(Duration::from_micros(lease)),
            clock: Arc::new(clock),
        }
    }

    pub fn apply(&self, command: Command) -> Result<()> {
        self.authority.apply(self.primary, command).map(drop)
    }

    pub fn isolate(&self, node: u32, isolated: bool) {
        let mut extra = self.extra.lock().unwrap();
        if isolated {
            extra.isolated.insert(NodeId(node));
        } else {
            extra.isolated.remove(&NodeId(node));
        }
    }

    pub fn expire(&self) -> Vec<NodeId> {
        self.authority
            .expire_nodes(self.primary, self.lease + MARGIN)
            .unwrap()
    }

    pub fn current(&self) -> Arc<Snapshot> {
        let extra = self.extra.lock().unwrap();
        let routing = self.authority.snapshot();
        let chains = routing.chains.iter().map(|(&id, chain)| {
            let member = |&target: &TargetId| {
                let info = &routing.targets[&target];
                let (client, peer) = extra.addresses[&info.node];
                Member {
                    target,
                    node: info.node,
                    state: info.public,
                    disabled: info.disabled,
                    enabled: info.enabled,
                    client,
                    peer,
                }
            };
            let route = ChainRoute {
                version: chain.version,
                members: chain.targets.iter().map(member).collect(),
            };
            (id, route)
        });
        Arc::new(Snapshot {
            cluster: CLUSTER,
            version: RoutingInfoVersion(routing.version.get() + extra.moves),
            chains: chains.collect(),
        })
    }

    fn check(&self, extra: &Extra, claim: &Claim) -> Result<()> {
        let routing = self.authority.snapshot();
        let protected = routing.targets.get(&claim.target).is_some_and(|t| {
            t.chain.is_some()
                && matches!(
                    t.public,
                    PublicTargetState::Serving | PublicTargetState::LastSrv
                )
        });
        if let Some(known) = extra.disks.get(&claim.target)
            && protected
        {
            if known.disk != claim.disk {
                return Err(stale("another disk holds the serving replica"));
            }
            if known.adopted > claim.adopted {
                return Err(stale("disk was rolled back"));
            }
        }
        Ok(())
    }
}

impl RouteSource for Manager {
    async fn snapshot(&self) -> Result<Arc<Snapshot>> {
        Ok(self.current())
    }
}

impl Membership for Manager {
    async fn register(&self, node: Registration) -> Result<()> {
        let mut extra = self.extra.lock().unwrap();
        if extra.isolated.contains(&node.node) {
            return Err(ThreeFsError::new(StatusCode::Unavailable, "isolated"));
        }
        for claim in &node.claims {
            self.check(&extra, claim)?;
        }
        let address = (node.client, node.peer);
        if extra.addresses.insert(node.node, address) != Some(address) {
            extra.moves += 1;
        }
        self.apply(Command::Register(node.node))?;
        for claim in node.claims {
            if !self
                .authority
                .snapshot()
                .targets
                .contains_key(&claim.target)
            {
                self.apply(Command::AddTarget {
                    id: claim.target,
                    node: node.node,
                })?;
            }
            extra.disks.insert(claim.target, claim);
        }
        Ok(())
    }

    async fn heartbeat(
        &self,
        node: NodeId,
        claims: Vec<Claim>,
        unreachable: Vec<Unreachable>,
    ) -> Result<Grant> {
        let mut extra = self.extra.lock().unwrap();
        if extra.isolated.contains(&node) {
            return Err(ThreeFsError::new(StatusCode::Unavailable, "isolated"));
        }
        for claim in claims {
            self.check(&extra, &claim)?;
            extra.disks.insert(claim.target, claim);
        }
        let version = self.authority.heartbeat(self.primary, node)?;
        let routing = self.authority.snapshot();
        let now = (1, self.clock.now_micros());
        let leave = self.complaints.hear(now, &routing, node, &unreachable);
        Ok(Grant {
            leave,
            lease_micros: self.lease,
            routing: RoutingInfoVersion(version.get() + extra.moves),
        })
    }

    async fn report(
        &self,
        target: TargetId,
        chain: ChainId,
        version: ChainVersion,
        state: LocalTargetState,
    ) -> Result<()> {
        let node = self.authority.snapshot().targets[&target].node;
        if self.extra.lock().unwrap().isolated.contains(&node) {
            return Err(ThreeFsError::new(StatusCode::Unavailable, "isolated"));
        }
        self.apply(Command::Report {
            id: target,
            chain,
            state,
            version,
        })
    }
}

pub struct Cluster {
    pub root: PathBuf,
    pub clock: ManualClock,
    pub manager: Arc<Manager>,
    pub servers: BTreeMap<u32, StorageServer<Manager>>,
}

impl Drop for Cluster {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

pub fn scratch(name: &str) -> PathBuf {
    let root = option_env!("CARGO_TARGET_TMPDIR")
        .map_or_else(std::env::temp_dir, PathBuf::from)
        .join(format!("server-{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).unwrap();
    root
}

pub fn copy_dir(from: &Path, to: &Path) {
    let _ = fs::remove_dir_all(to);
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        fs::copy(entry.path(), to.join(entry.file_name())).unwrap();
    }
}

/// Offset, end and operation of each record in a chunk store's log.
fn records(log: &[u8]) -> Vec<(usize, usize, u8)> {
    let mut at = if log[7] == 3 { 20 } else { 28 };
    let mut found = Vec::new();
    while let Some(header) = log.get(at..at + 19) {
        let op = header[8];
        if op == 0 {
            break;
        }
        let id = usize::from(u16::from_le_bytes([header[9], header[10]]));
        let extra = if matches!(op, 1 | 2 | 6) { 19 } else { 0 };
        let end = at + 19 + id + extra;
        found.push((at, end, op));
        at = end;
    }
    found
}

/// The log of a store that may be in use.
fn log_end(dir: &Path) -> usize {
    let log = fs::read(dir.join("metadata.wal")).unwrap();
    records(&log).last().map_or(0, |(_, end, _)| *end)
}

/// Closing a store writes its deferred commits, which a real crash does not.
/// Take back the commits at the end of the log, but none before `keep`.
/// Returns how many there were.
pub fn lose_commits(dir: &Path, keep: usize) -> usize {
    let path = dir.join("metadata.wal");
    let log = fs::read(&path).unwrap();
    let records = records(&log);
    let lost = records
        .iter()
        .rev()
        .take_while(|(at, _, op)| *at >= keep && *op == 3)
        .count();
    if lost > 0 {
        let file = fs::File::options().write(true).open(&path).unwrap();
        let end = records[records.len() - lost].0;
        file.set_len(end as u64).unwrap();
    }
    lost
}

pub fn config(root: &Path, node: u32, background: bool) -> StorageConfig {
    StorageConfig {
        cluster: CLUSTER,
        node: NodeId(node),
        client: ([127, 0, 0, 1], 0).into(),
        peer: ([127, 0, 0, 1], 0).into(),
        advertise: None,
        client_limits: ServerLimits::default(),
        peer_limits: ServerLimits::default(),
        targets: vec![TargetPath {
            id: TargetId(node.into()),
            path: root.join(node.to_string()),
        }],
        peer_timeout: Duration::from_millis(PEER_TIMEOUT.load(Ordering::SeqCst)),
        disk_timeout: Duration::from_millis(DISK_TIMEOUT.load(Ordering::SeqCst)),
        scrub: 0,
        forget_after: Duration::ZERO,
        background,
        security: Default::default(),
    }
}

impl Cluster {
    /// Nodes 1 to `n` with one target each, in one chain in that order.
    pub async fn new(name: &str, n: u32) -> Result<Self> {
        Self::with_layout(name, n, LAYOUT).await
    }

    /// Nothing but the authority.
    pub fn empty(name: &str) -> Self {
        let clock = ManualClock::default();
        Self {
            root: scratch(name),
            manager: Arc::new(Manager::new(clock.clone(), LEASE)),
            clock,
            servers: BTreeMap::new(),
        }
    }

    pub async fn with_layout(name: &str, n: u32, layout: EngineConfig) -> Result<Self> {
        let mut cluster = Self::empty(name);
        for node in 1..=n {
            format_target(&cluster.path(node), CLUSTER, TargetId(node.into()), layout)?;
            cluster.start(node).await?;
        }
        cluster.manager.apply(Command::SetChain {
            id: CHAIN,
            targets: (1..=n).map(|t| TargetId(t.into())).collect(),
        })?;
        cluster.settle().await;
        Ok(cluster)
    }

    /// Wait until a killed server has let go of its disk, and take back what
    /// closing it has written.
    pub async fn close(&self, node: u32) {
        let Ok(keep) = fs::read_to_string(self.killed(node)) else {
            return;
        };
        // A test may have replaced the disk since.
        if let Ok(extents) = fs::File::open(self.path(node).join("extents.bin")) {
            while extents.try_lock().is_err() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            lose_commits(&self.path(node), keep.parse().unwrap());
        }
        fs::remove_file(self.killed(node)).unwrap();
    }

    /// Notes how long the log was when the server was killed.
    fn killed(&self, node: u32) -> PathBuf {
        self.root.join(format!("killed-{node}"))
    }

    pub fn path(&self, node: u32) -> PathBuf {
        self.root.join(node.to_string())
    }

    /// A crashed server can briefly hold its disk until running I/O ends.
    pub async fn start(&mut self, node: u32) -> Result<()> {
        let config = config(&self.root, node, false);
        self.start_with(config).await
    }

    /// Start a server whose peer port accepts only the returned connection.
    /// Others can connect, but never get an answer.
    pub async fn start_hung(&mut self, node: u32) -> Result<TcpStream> {
        let mut config = config(&self.root, node, false);
        config.peer_limits = ServerLimits {
            connections: 1,
            slots: 2,
        };
        self.start_with(config).await?;
        let mut stream = TcpStream::connect(self.servers[&node].addresses().1).await?;
        // Say hello, so that the server does not hang up.
        stream.write_all(b"3FHI\x01\x01\0\0").await?;
        stream.read_exact(&mut [0; 8]).await?;
        Ok(stream)
    }

    pub async fn start_with(&mut self, config: StorageConfig) -> Result<()> {
        let node = config.node.get();
        self.close(node).await;
        for attempt in 0.. {
            let started = StorageServer::start(
                config.clone(),
                Arc::clone(&self.manager),
                Arc::new(self.clock.clone()),
            )
            .await;
            match started {
                Err(error) if error.message() == "engine already open" && attempt < 5000 => {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                Err(error) => return Err(error),
                Ok(server) => {
                    self.servers.insert(config.node.get(), server);
                    break;
                }
            }
        }
        Ok(())
    }

    /// Commits that were not durable yet are lost.
    pub fn kill(&mut self, node: u32) {
        let end = log_end(&self.path(node));
        fs::write(self.killed(node), end.to_string()).unwrap();
        drop(self.servers.remove(&node).expect("running server"));
    }

    /// One heartbeat and one attempt to follow routing on every server.
    pub async fn round(&self) -> std::result::Result<(), String> {
        self.round_except(0).await
    }

    async fn round_except(&self, lost: u32) -> std::result::Result<(), String> {
        let before = self.manager.current().version;
        let mut state = Ok(());
        for (node, server) in self.servers.iter().filter(|(node, _)| **node != lost) {
            let beat = server.heartbeat().await.map(|()| true);
            let step = server.advance().await;
            for result in [beat, step] {
                if result != Ok(true) {
                    state = Err(format!("node {node}: {result:?}"));
                }
            }
        }
        if self.manager.current().version != before {
            state = Err("routing changed".into());
        }
        state
    }

    /// Repeat until all servers are done with the current routing.
    pub async fn settle(&self) {
        self.settle_except(0).await;
    }

    /// The same without a server that cannot get anywhere.
    pub async fn settle_except(&self, lost: u32) {
        let mut last = Ok(());
        for _ in 0..300 {
            last = self.round_except(lost).await;
            if last.is_ok() {
                return;
            }
            tokio::task::yield_now().await;
        }
        let status = self.servers.values().map(StorageServer::status);
        panic!(
            "cluster did not settle: {last:?}, {:?}, {:?}",
            self.route(),
            status.collect::<Vec<_>>()
        );
    }

    /// Let the leases of all silent nodes run out while the others renew.
    pub async fn expire(&self) -> Vec<NodeId> {
        let mut passed = 0;
        while passed < LEASE + MARGIN {
            self.clock.pass(LEASE / 2);
            passed += LEASE / 2;
            for server in self.servers.values() {
                let _ = server.heartbeat().await;
            }
        }
        self.manager.expire()
    }

    pub fn route(&self) -> ChainRoute {
        self.manager.current().chains[&CHAIN].clone()
    }

    /// Nodes that serve, in chain order.
    pub fn serving(&self) -> Vec<u32> {
        self.route().serving().map(|m| m.node.get()).collect()
    }

    pub fn at(&self) -> ChainEpoch {
        ChainEpoch {
            chain: CHAIN,
            version: self.route().version,
        }
    }

    pub async fn write(&self, node: u32, key: &str, sequence: u64, data: &str) -> Result<u32> {
        let address = self.servers[&node].addresses().0;
        write(address, self.at(), key, sequence, data).await
    }

    pub async fn read(&self, node: u32, key: &str) -> Result<Option<String>> {
        read(self.servers[&node].addresses().0, self.at(), key).await
    }

    /// Every serving replica must return the same value.
    pub async fn check(&self, key: &str, expected: Option<&str>) {
        for node in self.serving() {
            let value = self.read(node, key).await;
            assert_eq!(value, Ok(expected.map(str::to_owned)), "{key} at {node}");
        }
    }
}

pub async fn call<R: RpcRequest>(address: SocketAddr, request: &R) -> Result<R::Response> {
    let server = NodeId(0);
    let transport = TcpTransport::connect(NodeId(99), server, address).await?;
    let reply = transport.call(server, request.encode_request(5)?).await?;
    R::decode_response(5, &reply)
}

/// Connections for clients in a loop. Each new one leaves a local port behind
/// for a while, and some systems have only a few thousand.
#[allow(dead_code)] // not used by every test file
#[derive(Default)]
pub struct Pool(Mutex<BTreeMap<SocketAddr, TcpTransport>>);

#[allow(dead_code)]
impl Pool {
    pub async fn call<R: RpcRequest>(
        &self,
        address: SocketAddr,
        request: &R,
    ) -> Result<R::Response> {
        let server = NodeId(0);
        let known = self.0.lock().unwrap().get(&address).cloned();
        let transport = match known.filter(TcpTransport::is_connected) {
            Some(transport) => transport,
            None => {
                let new = TcpTransport::connect(NodeId(99), server, address).await?;
                self.0.lock().unwrap().insert(address, new.clone());
                new
            }
        };
        let reply = transport.call(server, request.encode_request(5)?).await?;
        R::decode_response(5, &reply)
    }
}

pub fn tag(client: u128, sequence: u64) -> UpdateTag {
    UpdateTag {
        client: ClientId(client),
        channel: ChannelId(1),
        sequence: ChannelSeqNum(sequence),
    }
}

/// Replaces the whole value. Values in one test have equal lengths.
pub async fn write(
    address: SocketAddr,
    at: ChainEpoch,
    key: &str,
    sequence: u64,
    data: &str,
) -> Result<u32> {
    let request = WriteChunk {
        at,
        chunk: ChunkId::new(key),
        tag: tag(1, sequence),
        flags: 0,
        offset: 0,
        data: Bytes::copy_from_slice(data.as_bytes()),
    };
    Ok(call(address, &request).await?.version.get())
}

pub async fn read(address: SocketAddr, at: ChainEpoch, key: &str) -> Result<Option<String>> {
    let range = ChunkRange {
        chunk: ChunkId::new(key),
        offset: 0,
        len: 2048,
    };
    let request = ReadChunks {
        at,
        ranges: vec![range],
    };
    let mut values = call(address, &request).await?.values;
    assert_eq!(values.len(), 1);
    Ok(values
        .remove(0)
        .map(|data| String::from_utf8(data.to_vec()).unwrap()))
}

/// Test files that share this module use different parts of it.
#[allow(dead_code)]
pub async fn update(
    address: SocketAddr,
    at: ChainEpoch,
    key: &str,
    sequence: u64,
    guard: ChunkGuard,
    change: ChunkChange,
) -> Result<u32> {
    let request = ReplaceChunk {
        at,
        chunk: ChunkId::new(key),
        tag: tag(1, sequence),
        flags: 0,
        guard,
        change,
    };
    Ok(call(address, &request).await?.version.get())
}
