use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use threefs_core::{Result, StatusCode, ThreeFsError};
use threefs_net::{Role, Security, ServerLimits, TcpServer};
use threefs_proto::services::MetaService;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::MissedTickBehavior;

use crate::{
    Arbiter, Collected, FileStorage, MetaStore, PartitionedKv, Replica, ReplicaNetwork,
    TransactionalKv,
};

/// A metadata daemon. Dropping it closes its connections and stops its
/// background work. Either can only interrupt a transaction as a whole.
pub struct MetaServer {
    server: TcpServer,
    maintenance: JoinHandle<()>,
    last: Report,
    failure: Option<watch::Receiver<Option<ThreeFsError>>>,
}

/// Clients keep a connection open while they do nothing.
const LIMITS: ServerLimits = ServerLimits {
    connections: 4096,
    slots: 4 * 4096,
};

/// What this server does for its store.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum MetaRole {
    /// It answers nothing at the moment.
    #[default]
    None,
    /// It answers what changes nothing.
    Backup,
    Primary,
}

/// The state of a server, for monitoring.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MetaStatus {
    pub role: MetaRole,
    /// Rounds of background work since the start, and those of them that could
    /// not even look for work.
    pub rounds: u64,
    pub failed_rounds: u64,
    /// The sum over all rounds, but `in_use` and `error` of the latest one.
    pub collected: Collected,
}

#[derive(Default)]
struct Progress {
    last: Option<Result<Collected>>,
    status: MetaStatus,
}

impl Progress {
    fn record(&mut self, done: Result<Collected>) {
        let status = &mut self.status;
        status.rounds += 1;
        match &done {
            Ok(round) => {
                status.collected.in_use = 0;
                status.collected.error = None;
                status.collected.add(round.clone());
            }
            Err(error) => {
                status.failed_rounds += 1;
                status.collected.error = Some(error.clone());
            }
        }
        self.last = Some(done);
    }
}

type Report = Arc<Mutex<Progress>>;

fn lock(report: &Report) -> MutexGuard<'_, Progress> {
    report.lock().expect("report lock")
}

/// Never returns.
async fn maintain<K: TransactionalKv, S: FileStorage>(
    store: &MetaStore<K, S>,
    interval: Duration,
    report: &Report,
) {
    store.await_reports();
    let mut ticks = tokio::time::interval(interval.max(Duration::from_millis(1)));
    ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        ticks.tick().await;
        let done = store.collect().await;
        lock(report).record(done);
    }
}

impl MetaServer {
    /// Serve a store on `addr`, and run [`MetaStore::collect`] at this
    /// interval. Needs a Tokio runtime. Trusts everyone on the network.
    pub async fn start<K: TransactionalKv, S: FileStorage>(
        addr: SocketAddr,
        store: MetaStore<K, S>,
        interval: Duration,
    ) -> Result<Self> {
        Self::start_secure(addr, &Security::trusted_network(), store, interval).await
    }

    /// Like [`Self::start`], for callers with a certificate only, unless
    /// `security` trusts the network.
    pub async fn start_secure<K: TransactionalKv, S: FileStorage>(
        addr: SocketAddr,
        security: &Security,
        store: MetaStore<K, S>,
        interval: Duration,
    ) -> Result<Self> {
        let service = store.clone();
        let server = TcpServer::bind_secure(addr, LIMITS, security, move |_, packet| {
            let service = service.clone();
            async move { service.dispatch(&packet).await }
        })
        .await?;
        let last = Report::default();
        lock(&last).status.role = MetaRole::Primary;
        let report = Arc::clone(&last);
        let maintenance = tokio::spawn(async move { maintain(&store, interval, &report).await });
        Ok(Self {
            server,
            maintenance,
            last,
            failure: None,
        })
    }

    /// Serve one replica of a store. It answers the other replicas on the same
    /// address. A backup answers requests that change nothing, as current as the
    /// primary would. Others fail there with `Unavailable`, and clients then
    /// have to try the other servers. `open` attaches to the store each time
    /// that this replica changes its role.
    pub async fn start_replica<A, N, S, F, Fut>(
        addr: SocketAddr,
        security: &Security,
        replica: Replica<A, N>,
        open: F,
        interval: Duration,
    ) -> Result<Self>
    where
        A: Arbiter,
        N: ReplicaNetwork,
        S: FileStorage,
        F: Fn(PartitionedKv) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<MetaStore<PartitionedKv, S>>> + Send + 'static,
    {
        security.expect(Role::Meta, replica.node())?;
        let mut leading = replica.leading();
        let mut following = replica.following();
        let (current, serving) = watch::channel(None::<MetaStore<PartitionedKv, S>>);
        let failure = Some(replica.failure());
        let server = TcpServer::bind_secure(addr, LIMITS, security, move |_, packet| {
            let internal = <Replica<A, N>>::METHODS.contains(&packet.header.method_id);
            let answer = internal.then(|| replica.handle(packet.clone()));
            let store = serving.borrow().clone();
            async move {
                match (answer, store) {
                    (Some(answer), _) => answer.await,
                    (None, Some(store)) => store.dispatch(&packet).await,
                    (None, None) => Err(ThreeFsError::new(
                        StatusCode::Unavailable,
                        "this server has no current metadata",
                    )),
                }
            }
        })
        .await?;
        let last = Report::default();
        let report = Arc::clone(&last);
        let maintenance = tokio::spawn(async move {
            loop {
                let primary = leading.borrow_and_update().clone();
                let backup = following.borrow_and_update().clone();
                let leads = primary.is_some();
                let work = async {
                    let Some(kv) = primary.or(backup) else {
                        return std::future::pending().await;
                    };
                    // Fails without enough copies, or if it was replaced, and
                    // on a backup until it hears from its primary.
                    let store = loop {
                        match open(kv.clone()).await {
                            Ok(store) => break store,
                            Err(error) => {
                                if leads {
                                    lock(&report).record(Err(error));
                                }
                                tokio::time::sleep(Duration::from_millis(50)).await;
                            }
                        }
                    };
                    current.send_replace(Some(store.clone()));
                    lock(&report).status.role = match leads {
                        true => MetaRole::Primary,
                        false => MetaRole::Backup,
                    };
                    if leads {
                        maintain(&store, interval, &report).await;
                    }
                    std::future::pending().await
                };
                let changed = tokio::select! {
                    () = work => Ok(()),
                    changed = leading.changed() => changed,
                    changed = following.changed() => changed,
                };
                current.send_replace(None);
                lock(&report).status.role = MetaRole::None;
                if changed.is_err() {
                    return;
                }
            }
        });
        Ok(Self {
            server,
            maintenance,
            last,
            failure,
        })
    }

    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.server.local_addr()
    }

    /// Returns once a replica stopped for good, for instance after an error on
    /// its disk. The process should then end.
    pub async fn failed(&self) -> ThreeFsError {
        if let Some(mut failure) = self.failure.clone()
            && let Ok(error) = failure.wait_for(Option::is_some).await
        {
            return error.clone().expect("checked");
        }
        std::future::pending().await
    }

    /// Result of the latest background round, once per round.
    #[must_use]
    pub fn take_report(&self) -> Option<Result<Collected>> {
        lock(&self.last).last.take()
    }

    #[must_use]
    pub fn status(&self) -> MetaStatus {
        lock(&self.last).status.clone()
    }
}

impl Drop for MetaServer {
    fn drop(&mut self) {
        self.maintenance.abort();
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    #[test]
    fn rounds_add_up() {
        let mut progress = Progress::default();
        let error = ThreeFsError::new(StatusCode::Unavailable, "down");
        let round = |inodes, in_use, error| Collected {
            inodes,
            in_use,
            failed: 1,
            error,
            ..Collected::default()
        };
        progress.record(Ok(round(3, 9, Some(error.clone()))));
        progress.record(Ok(round(4, 2, None)));
        let mut expected = MetaStatus {
            rounds: 2,
            collected: round(7, 2, None),
            ..MetaStatus::default()
        };
        expected.collected.failed = 2;
        assert_eq!(progress.status, expected);
        progress.record(Err(error.clone()));
        assert_eq!(progress.last, Some(Err(error.clone())));
        expected.rounds = 3;
        expected.failed_rounds = 1;
        expected.collected.error = Some(error);
        assert_eq!(progress.status, expected);
    }

    use bytes::Bytes;
    use threefs_core::{
        ChainTableId, ChainTableVersion, ClientId, Gid, NodeId, StatusCode, ThreeFsError, Uid,
    };
    use threefs_net::{CertificateAuthority, Identity, Protection, TcpTransport, Transport};
    use threefs_proto::services::{
        Caller, Layout, ListDirectory, MakeDirectory, PathAt, RemoveEntry, RemoveKind, RpcRequest,
        StatPath,
    };

    use super::*;
    use crate::{
        FixedChains, LocalArbiter, LogOptions, NoStorage, ReplicaOptions, StoreOptions,
        SystemClock, TcpPeers,
    };

    const SERVER: NodeId = NodeId(1);

    async fn start(root: &std::path::Path) -> (MetaServer, TcpTransport) {
        let kv = PartitionedKv::open(root, 8, LogOptions::default()).unwrap();
        let chains = FixedChains {
            table: ChainTableId(1),
            version: ChainTableVersion(1),
            chains: 3,
        };
        let layout = Layout::template(chains.table, 4096, 1);
        let options = StoreOptions::default();
        let store = MetaStore::open(kv, NoStorage, chains, SystemClock, layout, options)
            .await
            .unwrap();
        let addr = ([127, 0, 0, 1], 0).into();
        let server = MetaServer::start(addr, store, Duration::from_millis(5))
            .await
            .unwrap();
        let client = TcpTransport::connect(NodeId(9), SERVER, server.local_addr())
            .await
            .unwrap();
        (server, client)
    }

    async fn call<R: RpcRequest>(client: &TcpTransport, request: R) -> Result<R::Response> {
        let reply = client.call(SERVER, request.encode_request(1)?).await?;
        R::decode_response(1, &reply)
    }

    #[tokio::test]
    async fn a_restarted_server_keeps_the_tree() {
        let root = std::env::temp_dir().join(format!("3fsrs-meta-server-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let caller = Caller {
            uid: Uid(0),
            gid: Gid(0),
            groups: vec![],
            client: ClientId(1),
            request: 0,
        };
        let stat = |path: &'static str| StatPath {
            caller: caller.clone(),
            path: PathAt::root(path),
            follow: true,
        };
        let (server, client) = start(&root).await;
        for path in ["/a", "/a/b", "/gone"] {
            let request = MakeDirectory {
                caller: caller.clone(),
                path: PathAt::root(path),
                mode: 0o700,
                recursive: false,
                layout: None,
                blobs: false,
            };
            call(&client, request).await.unwrap();
        }
        let made = call(&client, stat("/a/b")).await.unwrap();
        let remove = RemoveEntry {
            caller: caller.clone(),
            path: PathAt::root("/gone"),
            kind: RemoveKind::Directory,
            expected: None,
        };
        call(&client, remove).await.unwrap();
        let missing = call(&client, stat("/gone")).await;
        assert_eq!(
            missing.map_err(|error: ThreeFsError| error.code()),
            Err(StatusCode::NotFound)
        );
        while server.take_report().is_none() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        let status = server.status();
        assert_eq!((status.role, status.failed_rounds), (MetaRole::Primary, 0));
        assert!(status.rounds > 0);
        drop((server, client));

        // The old daemon's tasks release the store once they are cancelled.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let (server, client) = start(&root).await;
        assert_eq!(call(&client, stat("/a/b")).await.unwrap(), made);
        let list = ListDirectory {
            caller,
            path: PathAt::root(""),
            after: Bytes::new(),
            limit: 0,
            attributes: false,
        };
        assert_eq!(call(&client, list).await.unwrap().entries.len(), 1);
        drop((server, client));
        std::fs::remove_dir_all(&root).unwrap();
    }

    /// Three servers on loopback. The one that serves stops, and the files stay.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn another_server_takes_over() {
        const NODES: [NodeId; 3] = [NodeId(1), NodeId(2), NodeId(3)];
        let base = std::env::temp_dir().join(format!("3fsrs-meta-group-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        // Hold all ports at once, so that they differ.
        let held: Vec<_> = NODES
            .iter()
            .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let addresses: HashMap<NodeId, SocketAddr> = NODES
            .into_iter()
            .zip(held.iter().map(|listener| listener.local_addr().unwrap()))
            .collect();
        drop(held);
        let authority = CertificateAuthority::create(&base.join("ca")).unwrap();
        let security = |role, node| {
            let identity = Identity { role, node };
            let dir = base.join(identity.to_string());
            authority.issue(identity, 1, &dir).unwrap();
            Security::open(&dir, Protection::Encrypted).unwrap()
        };
        let arbiter = LocalArbiter::new(NODES[0]);
        let mut servers = HashMap::new();
        for node in NODES {
            let mut options = ReplicaOptions::new(node, NODES.to_vec(), 5);
            options.heartbeat = Duration::from_millis(20);
            options.lease = Duration::from_millis(150);
            let peers =
                TcpPeers::new(node, addresses.clone()).with_security(security(Role::Meta, node));
            let root = base.join(node.get().to_string());
            let replica = Replica::start(&root, arbiter.clone(), peers, options)
                .await
                .unwrap();
            let open = |kv| {
                let chains = FixedChains {
                    table: ChainTableId(1),
                    version: ChainTableVersion(1),
                    chains: 3,
                };
                let layout = Layout::template(chains.table, 4096, 1);
                MetaStore::open(
                    kv,
                    NoStorage,
                    chains,
                    SystemClock,
                    layout,
                    StoreOptions::default(),
                )
            };
            let interval = Duration::from_millis(20);
            let certificate = security(Role::Meta, node);
            let server =
                MetaServer::start_replica(addresses[&node], &certificate, replica, open, interval);
            servers.insert(node, server.await.unwrap());
        }
        let caller = |request| Caller {
            uid: Uid(0),
            gid: Gid(0),
            groups: vec![],
            client: ClientId(1),
            request,
        };
        // Like a client that knows all servers: repeat until one confirms.
        let peers =
            TcpPeers::new(NodeId(9), addresses).with_security(security(Role::Client, NodeId(9)));
        let mkdir = async |number: u32| {
            for _ in 0..500 {
                for node in NODES {
                    let request = MakeDirectory {
                        caller: caller(u128::from(number) + 1),
                        path: PathAt::root(format!("/{number}")),
                        mode: 0o755,
                        recursive: false,
                        layout: None,
                        blobs: false,
                    };
                    let packet = request.encode_request(1).unwrap();
                    if let Ok(reply) = peers.call(node, packet).await
                        && MakeDirectory::decode_response(1, &reply).is_ok()
                    {
                        return node;
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            panic!("no server made directory {number}");
        };
        let first = mkdir(0).await;
        while arbiter.view().await.unwrap().members.len() < 3 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        for number in 1..20 {
            assert_eq!(mkdir(number).await, first);
        }
        let roles = || NODES.map(|node| servers[&node].status().role);
        // Backups open their store after they joined.
        for role in [MetaRole::Primary, MetaRole::Backup] {
            let expected = if role == MetaRole::Primary { 1 } else { 2 };
            while roles().iter().filter(|r| **r == role).count() != expected {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        assert_eq!(servers[&first].status().role, MetaRole::Primary);
        drop(servers.remove(&first));
        let second = mkdir(20).await;
        assert_ne!(first, second);
        let list = ListDirectory {
            caller: caller(0),
            path: PathAt::root(""),
            after: Bytes::new(),
            limit: 0,
            attributes: false,
        };
        let reply = peers.call(second, list.encode_request(1).unwrap()).await;
        let page = ListDirectory::decode_response(1, &reply.unwrap()).unwrap();
        assert_eq!(page.entries.len(), 21);
        // The other one answers reads as well, once it follows.
        let third = NODES.into_iter().find(|n| ![first, second].contains(n));
        let mut listed = 0;
        for _ in 0..500 {
            let reply = peers.call(third.unwrap(), list.encode_request(1).unwrap());
            if let Ok(reply) = reply.await {
                let page = ListDirectory::decode_response(1, &reply).unwrap();
                listed = page.entries.len();
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(listed, 21);
        drop(servers);
        tokio::time::sleep(Duration::from_millis(100)).await;
        std::fs::remove_dir_all(&base).unwrap();
    }
}
