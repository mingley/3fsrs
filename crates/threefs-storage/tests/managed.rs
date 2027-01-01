//! Storage servers registered with a real manager over TCP, in real time.
//! Waits for conditions. The length of a wait decides nothing.

mod cluster;

use std::collections::BTreeMap;
use std::fs;
use std::future::Future;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use cluster::{CHAIN, CLUSTER, LAYOUT, config, copy_dir, read, scratch};
use threefs_core::{
    ChainId, ChainVersion, ChunkId, LocalTargetState, NodeId, Result, StatusCode, TargetId,
    ThreeFsError,
};
use threefs_mgmtd::consensus::{FileDisk, Identity, Member, Timing};
use threefs_mgmtd::{
    Command, Fault, ManagerClient, ManagerServer, Replica, ReplicaConfig, ServerOptions,
    SteadyClock, initial_snapshot,
};
use threefs_proto::services::{ChainEpoch, Heartbeat, TargetReport, WriteChunk};
use threefs_storage::{
    ChainRoute, ClientConfig, ManagedMembership, Membership, Registration, RouteSource,
    StorageClient, StorageServer, TargetPath, format_target,
};
use tokio::time::{Instant, sleep};

const BUDGET: Duration = Duration::from_secs(30);

async fn eventually<T, F: Future<Output = Result<T>>>(mut work: impl FnMut() -> F) -> T {
    let deadline = Instant::now() + BUDGET;
    loop {
        match work().await {
            Ok(value) => return value,
            Err(error) if Instant::now() >= deadline => panic!("gave up: {error}"),
            Err(_) => sleep(Duration::from_millis(10)).await,
        }
    }
}

fn not_yet(reason: impl Into<String>) -> ThreeFsError {
    ThreeFsError::new(StatusCode::Unavailable, reason)
}

struct Site {
    root: PathBuf,
    /// Distinguishes the ports of tests in the same process.
    number: u16,
    client: Arc<ManagerClient>,
    routes: Arc<ManagedMembership>,
    storage: StorageClient<ManagedMembership>,
    servers: BTreeMap<u32, StorageServer<ManagedMembership>>,
    /// Servers do nothing by themselves, and a silent one stays online.
    patient: bool,
    manager: Option<ManagerServer>,
}

impl Drop for Site {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

impl Site {
    async fn new(name: &str, number: u16, nodes: u32) -> Result<Self> {
        Self::with_patience(name, number, nodes, false).await
    }

    async fn with_patience(name: &str, number: u16, nodes: u32, patient: bool) -> Result<Self> {
        let root = scratch(name);
        let dir = root.join("manager");
        let identity = Identity {
            cluster: CLUSTER,
            node: NodeId(1),
        };
        let listen = SocketAddr::from(([127, 0, 0, 1], node_port(number, 0)));
        let member = Member {
            addr: listen.to_string(),
            voter: true,
        };
        let members = BTreeMap::from([(NodeId(1), member)]);
        FileDisk::format(&dir, identity, initial_snapshot(members)?)?;
        let client = Arc::new(ManagerClient::new(
            NodeId(900),
            CLUSTER,
            vec![listen.to_string()],
        )?);
        let routes = Arc::new(ManagedMembership::new(Arc::clone(&client)));
        let mut site = Self {
            root,
            number,
            storage: StorageClient::new(Arc::clone(&routes), ClientConfig::default())?,
            routes,
            client,
            servers: BTreeMap::new(),
            patient,
            manager: None,
        };
        site.start_manager().await?;
        for node in 1..=nodes {
            format_target(&site.path(node), CLUSTER, TargetId(node.into()), LAYOUT)?;
            site.start(node).await;
        }
        let create = Command::SetChain {
            id: CHAIN,
            targets: (1..=nodes).map(|t| TargetId(t.into())).collect(),
        };
        site.client.apply(&create, BUDGET).await?;
        Ok(site)
    }

    async fn start_manager(&mut self) -> Result<()> {
        let config = ReplicaConfig {
            timing: Timing {
                heartbeat_micros: 50_000,
                election_micros: 400_000,
            },
            node_timeout_micros: if self.patient {
                3_600_000_000
            } else {
                2_000_000
            },
            ..ReplicaConfig::default()
        };
        let dir = self.root.join("manager");
        let listen = SocketAddr::from(([127, 0, 0, 1], node_port(self.number, 0)));
        let server = eventually(async || {
            let replica = Replica::open(&dir, config, SteadyClock::default())?;
            ManagerServer::start(replica, listen, ServerOptions::default()).await
        });
        self.manager = Some(server.await);
        Ok(())
    }

    fn path(&self, node: u32) -> PathBuf {
        self.root.join(node.to_string())
    }

    async fn try_start(&self, node: u32) -> Result<StorageServer<ManagedMembership>> {
        let (client, root) = (Arc::clone(&self.client), self.root.clone());
        start(client, root, self.number, node, self.patient).await
    }

    async fn start(&mut self, node: u32) {
        let server = eventually(|| self.try_start(node)).await;
        self.servers.insert(node, server);
    }

    async fn route(&self) -> Result<ChainRoute> {
        let snapshot = self.routes.snapshot().await?;
        let route = snapshot.chains.get(&CHAIN);
        route.cloned().ok_or_else(|| not_yet("no chain"))
    }

    async fn write(&self, data: &'static str) -> Result<()> {
        let request = WriteChunk {
            at: ChainEpoch {
                chain: CHAIN,
                version: ChainVersion(0),
            },
            chunk: ChunkId::new("k"),
            tag: self.storage.lane()?.tag(),
            flags: 0,
            offset: 0,
            data: data.into(),
        };
        self.storage.call(request, BUDGET).await.map(drop)
    }

    async fn complete(&self) {
        eventually(async || match self.route().await?.serving().count() {
            3 => Ok(()),
            n => Err(not_yet(format!("{n} serve"))),
        })
        .await;
    }

    /// Exactly these nodes serve, in this order, and all return the value.
    async fn check(&self, nodes: &[u32], data: &str) {
        eventually(async || {
            let route = self.route().await?;
            let serving: Vec<_> = route.serving().map(|m| m.node.get()).collect();
            if serving != nodes {
                return Err(not_yet(format!("{serving:?} serve instead of {nodes:?}")));
            }
            for member in route.serving() {
                let value = read(member.client, at(&route), "k").await?;
                assert_eq!(value.as_deref(), Some(data), "at {}", member.node);
            }
            Ok(())
        })
        .await;
    }
}

async fn start(
    client: Arc<ManagerClient>,
    root: PathBuf,
    number: u16,
    node: u32,
    patient: bool,
) -> Result<StorageServer<ManagedMembership>> {
    let mut config = config(&root, node, !patient);
    // Another address would have to wait for the old lease.
    config.client.set_port(node_port(number, node));
    config.peer.set_port(node_port(number, node) + 1);
    let second = root.join((node + 10).to_string());
    if second.exists() {
        config.targets.push(TargetPath {
            id: TargetId(u64::from(node) + 10),
            path: second,
        });
    }
    config.advertise = Some((config.client, config.peer));
    let membership = Arc::new(ManagedMembership::new(client));
    StorageServer::start(config, membership, Arc::new(SteadyClock::default())).await
}

fn at(route: &ChainRoute) -> ChainEpoch {
    ChainEpoch {
        chain: CHAIN,
        version: route.version,
    }
}

/// Below the usual ephemeral range, and different for parallel processes.
fn node_port(site: u16, node: u32) -> u16 {
    10_000 + (std::process::id() % 500) as u16 * 40 + site * 10 + node as u16 * 2
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn servers_follow_the_managers_through_failover_and_return() -> Result<()> {
    let mut site = Site::new("managed", 0, 3).await?;
    site.write("one").await?;
    site.check(&[1, 2, 3], "one").await;

    // A crash. The managers wait for the lease before the chain continues.
    drop(site.servers.remove(&1));
    site.write("two").await?;
    site.check(&[2, 3], "two").await;
    site.start(1).await;
    site.check(&[2, 3, 1], "two").await;

    // A shutdown hands over at once.
    site.servers.remove(&2).unwrap().shutdown().await?;
    assert_eq!(site.route().await?.serving().count(), 2);
    site.write("six").await?;
    site.check(&[3, 1], "six").await;

    // The last replica to serve holds data that no other disk has.
    site.servers.remove(&1).unwrap().shutdown().await?;
    site.write("ten").await?;
    let old = site.root.join("old");
    site.servers.remove(&3).unwrap().shutdown().await?;
    copy_dir(&site.path(3), &old);
    fs::remove_dir_all(site.path(3))?;
    format_target(&site.path(3), CLUSTER, TargetId(3), LAYOUT)?;
    let refused = site.try_start(3).await.err().map(|error| error.code());
    assert_eq!(refused, Some(StatusCode::VersionMismatch));
    site.start(1).await;
    site.start(2).await;
    assert_eq!(site.route().await?.serving().count(), 0);
    copy_dir(&old, &site.path(3));
    site.start(3).await;
    site.write("end").await?;
    site.complete().await;

    // An operator takes one out and back in.
    site.client
        .apply(&Command::DisableTarget(TargetId(1)), BUDGET)
        .await?;
    site.check(&[3, 2], "end").await;
    site.client
        .apply(&Command::EnableTarget(TargetId(1)), BUDGET)
        .await?;
    site.complete().await;

    // A disk that has gone back in time must not come back as it is.
    site.servers.remove(&3).unwrap().shutdown().await?;
    let new = site.root.join("new");
    copy_dir(&site.path(3), &new);
    copy_dir(&old, &site.path(3));
    let refused = site.try_start(3).await.err();
    let refused = refused.expect("a rolled back disk was accepted");
    assert!(refused.message().contains("RolledBack"), "{refused}");
    copy_dir(&new, &site.path(3));
    site.start(3).await;
    site.complete().await;
    let route = site.route().await?;
    let order: Vec<_> = route.serving().map(|m| m.node.get()).collect();
    site.check(&order, "end").await;
    for server in std::mem::take(&mut site.servers).into_values() {
        server.shutdown().await?;
    }
    Ok(())
}

/// Each server has a target in two chains. One of them loses a disk.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_starts_without_a_disk_and_gets_it_back() -> Result<()> {
    const LOST: TargetId = TargetId(12);
    let mut site = Site::new("missing", 1, 3).await?;
    for node in 1..=3 {
        let target = TargetId(u64::from(node) + 10);
        format_target(&site.path(node + 10), CLUSTER, target, LAYOUT)?;
        site.servers.remove(&node).unwrap().shutdown().await?;
        site.start(node).await;
    }
    let create = Command::SetChain {
        id: SECOND,
        targets: [11, 12, 13].map(TargetId).to_vec(),
    };
    site.client.apply(&create, BUDGET).await?;
    let serving = async |site: &Site, first, second| {
        eventually(async || {
            let snapshot = site.routes.snapshot().await?;
            let count = |chain| snapshot.chains[&chain].serving().count();
            match (count(CHAIN), count(SECOND)) {
                found if found == (first, second) => Ok(()),
                found => Err(not_yet(format!("{found:?} serve"))),
            }
        })
        .await;
    };
    let fault = async |site: &Site| {
        let routing = site.client.routing(Default::default(), BUDGET).await?;
        Ok::<_, ThreeFsError>(routing.unwrap().targets[&LOST].fault)
    };
    serving(&site, 3, 3).await;
    site.write("one").await?;
    let (disk, kept, old) = (site.path(12), site.root.join("kept"), site.root.join("old"));
    let server = site.servers.remove(&2).unwrap();
    eventually(async || {
        let ready = server.status().iter().all(|target| target.reads);
        ready.then_some(()).ok_or_else(|| not_yet("still joining"))
    })
    .await;
    server.shutdown().await?;
    serving(&site, 2, 2).await;
    copy_dir(&disk, &old);
    // It catches up under a later chain version than the copy has.
    site.start(2).await;
    serving(&site, 3, 3).await;

    // A crash, and a start before the managers have noticed it.
    drop(site.servers.remove(&2));
    eventually(async || {
        let extents = fs::File::open(disk.join("extents.bin"))?;
        let free = extents.try_lock().is_ok();
        free.then_some(()).ok_or_else(|| not_yet("still open"))
    })
    .await;
    fs::rename(&disk, &kept)?;
    fs::create_dir(&disk)?;
    let server = site.try_start(2).await?;
    site.servers.insert(2, server);
    serving(&site, 3, 2).await;
    assert_eq!(fault(&site).await?, Some(Fault::Missing));
    site.write("two").await?;
    let version = site.route().await?.version;

    let trouble = |site: &Site| {
        let status = site.servers[&2].status().remove(1);
        assert_eq!(status.target, LOST);
        format!("{status:?}")
    };
    assert!(trouble(&site).contains("waits for an operator"));
    for reason in ["no formatted disk", "instead of", "OtherDisk", "RolledBack"] {
        match reason {
            "instead of" => format_target(&disk, CLUSTER, TargetId(13), LAYOUT)?,
            "OtherDisk" => {
                fs::remove_dir_all(&disk)?;
                format_target(&disk, CLUSTER, LOST, LAYOUT)?;
            }
            "RolledBack" => copy_dir(&old, &disk),
            _ => {}
        }
        site.servers[&2].reopen_target(LOST)?;
        eventually(async || match trouble(&site) {
            text if text.contains(reason) && text.contains("waits for an operator") => Ok(()),
            text => Err(not_yet(format!("{reason}: {text}"))),
        })
        .await;
        if reason == "no formatted disk" {
            assert_eq!(fs::read_dir(&disk)?.count(), 0, "nothing is written");
        }
        assert_eq!(fault(&site).await?, Some(Fault::Missing));
        // The other target has not even noticed.
        let route = site.route().await?;
        assert_eq!((route.version, route.serving().count()), (version, 3));
        for member in route.serving() {
            let value = read(member.client, at(&route), "k").await?;
            assert_eq!(value.as_deref(), Some("two"), "at {}", member.node);
        }
    }
    copy_dir(&kept, &disk);
    site.servers[&2].reopen_target(LOST)?;
    serving(&site, 3, 3).await;
    assert_eq!(fault(&site).await?, None);
    assert_eq!(site.route().await?.version, version);
    eventually(async || match site.servers[&2].status().remove(1).trouble {
        None => Ok(()),
        Some(trouble) => Err(trouble),
    })
    .await;

    // A new disk in its place, without another restart.
    site.servers.remove(&2).unwrap().shutdown().await?;
    fs::remove_dir_all(&disk)?;
    fs::create_dir(&disk)?;
    site.start(2).await;
    let set = |targets: &[u64]| Command::SetChain {
        id: SECOND,
        targets: targets.iter().copied().map(TargetId).collect(),
    };
    for command in [set(&[11, 13]), Command::RemoveTarget(LOST)] {
        site.client.apply(&command, BUDGET).await?;
    }
    format_target(&disk, CLUSTER, LOST, LAYOUT)?;
    site.servers[&2].reopen_target(LOST)?;
    let refill = set(&[11, 13, 12]);
    eventually(|| site.client.apply(&refill, BUDGET)).await;
    serving(&site, 3, 3).await;
    assert_eq!(fault(&site).await?, None);

    // Mixed up disks, and a server without any, are for a person to solve.
    site.servers.remove(&2).unwrap().shutdown().await?;
    fs::remove_dir_all(&disk)?;
    format_target(&disk, CLUSTER, TargetId(13), LAYOUT)?;
    let refused = site.try_start(2).await.err().expect("another disk");
    assert!(refused.message().contains("instead of"), "{refused}");
    for disk in [&disk, &site.path(2)] {
        fs::remove_dir_all(disk)?;
    }
    fs::create_dir(&disk)?;
    let refused = site.try_start(2).await.err().expect("no disk");
    assert!(
        refused.message().contains("no target can be opened"),
        "{refused}"
    );
    assert!(!site.path(2).exists() && fs::read_dir(&disk)?.count() == 0);
    Ok(())
}

const SECOND: ChainId = ChainId(2);

/// Two chains across three servers. Leases last for an hour, so whatever waits
/// for the end of one never comes back. Servers act only when told to.
struct Patient(Site);

impl Patient {
    async fn new(name: &str, number: u16) -> Result<Self> {
        let mut site = Site::with_patience(name, number, 3, true).await?;
        for node in 1..=3 {
            let target = TargetId(u64::from(node) + 10);
            format_target(&site.path(node + 10), CLUSTER, target, LAYOUT)?;
            site.servers.remove(&node).unwrap().shutdown().await?;
            site.start(node).await;
        }
        let targets = [11, 12, 13].map(TargetId).to_vec();
        let create = Command::SetChain {
            id: SECOND,
            targets,
        };
        site.client.apply(&create, BUDGET).await?;
        let patient = Self(site);
        patient.serving(3, 3).await;
        Ok(patient)
    }

    async fn round(&self) -> Result<()> {
        for server in self.0.servers.values() {
            server.heartbeat().await?;
            let _ = server.advance().await;
        }
        Ok(())
    }

    /// This many targets of each chain serve, and their servers know it.
    async fn serving(&self, first: usize, second: usize) {
        eventually(async || {
            self.round().await?;
            let snapshot = self.0.routes.snapshot().await?;
            let count = |chain| snapshot.chains[&chain].serving().count();
            let found = (count(CHAIN), count(SECOND));
            let status = self.0.servers.values().flat_map(StorageServer::status);
            let reads = status.filter(|target| target.reads).count();
            match found == (first, second) && reads == first + second {
                true => Ok(()),
                false => Err(not_yet(format!("{found:?} serve, {reads} are ready"))),
            }
        })
        .await;
    }

    /// Chain versions, and why the managers do without target 12.
    async fn state(&self) -> Result<(ChainVersion, ChainVersion, Option<Fault>)> {
        let routing = self.0.client.routing(Default::default(), BUDGET).await?;
        let routing = routing.unwrap();
        let version = |chain| routing.chains[&chain].version;
        let fault = routing.targets[&TargetId(12)].fault;
        Ok((version(CHAIN), version(SECOND), fault))
    }

    /// Server 2 ends without a word to anybody.
    async fn crash(&mut self) {
        drop(self.0.servers.remove(&2));
        self.released().await;
    }

    /// Wait for what the end of a real process would release at once.
    async fn released(&self) {
        for disk in [2, 12] {
            let path = self.0.path(disk).join("extents.bin");
            eventually(async || match fs::File::open(&path)?.try_lock() {
                Ok(()) => Ok(()),
                Err(_) => Err(not_yet("still open")),
            })
            .await;
        }
        for port in [0, 1].map(|n| node_port(self.0.number, 2) + n) {
            eventually(async || Ok(std::net::TcpListener::bind(("127.0.0.1", port))?)).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_missing_disk_does_not_hold_up_the_others_until_a_lease_ends() -> Result<()> {
    let mut c = Patient::new("patient", 2).await?;
    let (disk, kept) = (c.0.path(12), c.0.root.join("kept"));
    let (first, mut second, _) = c.state().await?;
    for election in [false, true] {
        c.crash().await;
        fs::rename(&disk, &kept)?;
        fs::create_dir(&disk)?;
        let server = if election {
            // The leader is gone when the server starts.
            c.0.manager = None;
            let site = &mut c.0;
            let (client, root) = (Arc::clone(&site.client), site.root.clone());
            let (number, patient) = (site.number, site.patient);
            let start = tokio::spawn(start(client, root, number, 2, patient));
            sleep(Duration::from_millis(100)).await;
            site.start_manager().await?;
            start.await.expect("start")?
        } else {
            c.0.try_start(2).await?
        };
        c.0.servers.insert(2, server);
        assert_eq!(c.state().await?.2, Some(Fault::Missing));
        c.serving(3, 2).await;
        let (same, next, _) = c.state().await?;
        assert_eq!(same, first, "the other chain never noticed");
        assert!(next > second);

        // It registers again with the disk.
        fs::remove_dir(&disk)?;
        fs::rename(&kept, &disk)?;
        c.0.servers[&2].reopen_target(TargetId(12))?;
        c.serving(3, 3).await;
        let (same, latest, fault) = c.state().await?;
        assert_eq!((same, fault), (first, None));
        second = latest;
    }

    // With another disk it does not start, and says so at once.
    c.crash().await;
    fs::rename(&disk, &kept)?;
    format_target(&disk, CLUSTER, TargetId(12), LAYOUT)?;
    let refused = c.0.try_start(2).await.err().expect("another disk");
    assert!(refused.message().contains("OtherDisk"), "{refused}");
    c.released().await;
    fs::remove_dir_all(&disk)?;
    fs::rename(&kept, &disk)?;
    let server = c.0.try_start(2).await?;
    c.0.servers.insert(2, server);
    c.serving(3, 3).await;
    assert_eq!(c.state().await?.0, first);
    Ok(())
}

/// Old messages, and processes that cannot know that they are alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nobody_takes_a_target_away_from_a_process_that_may_serve_it() -> Result<()> {
    let c = Patient::new("fenced", 3).await?;
    let before = c.state().await?;
    let routing = c.0.client.routing(Default::default(), BUDGET).await?;
    let node = routing.unwrap().nodes[&NodeId(2)].clone();
    let address = |text: &Option<String>| text.as_ref().unwrap().parse().unwrap();
    let only_first = |alone, port| {
        let mut client: SocketAddr = address(&node.addr);
        client.set_port(client.port() + port);
        Registration {
            node: NodeId(2),
            client,
            peer: address(&node.peer_addr),
            claims: Vec::new(),
            alone,
        }
    };
    for (alone, port) in [(false, 0), (true, 1)] {
        let other = ManagedMembership::new(Arc::clone(&c.0.client));
        let refused = other.register(only_first(alone, port)).await.unwrap_err();
        // The client asks until its time is up, possibly during an attempt.
        let codes = [StatusCode::Unavailable, StatusCode::TimedOut];
        assert!(codes.contains(&refused.code()), "{refused}");
        assert_eq!(c.state().await?, before);
    }

    // What an earlier process of this node sent, or this one before it found
    // the disk, arrives again.
    let late = |version| Heartbeat {
        cluster: CLUSTER,
        node: NodeId(2),
        incarnation: node.incarnation - 1,
        targets: vec![TargetReport {
            target: TargetId(12),
            chain: SECOND,
            chain_version: version,
            state: LocalTargetState::Offline,
        }],
        unreachable: Vec::new(),
    };
    let refused = c.0.client.call(&late(before.1), BUDGET).await.unwrap_err();
    assert_eq!(refused.code(), StatusCode::VersionMismatch);
    let old = Heartbeat {
        incarnation: node.incarnation,
        ..late(ChainVersion(before.1.get() - 1))
    };
    c.0.client.call(&old, BUDGET).await?;
    assert_eq!(c.state().await?, before);
    c.serving(3, 3).await;
    Ok(())
}
