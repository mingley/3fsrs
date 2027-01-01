//! Real managers, disks and sockets in one process.

use std::collections::BTreeMap;
use std::fs;
use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use threefs_core::{
    ChainId, LocalTargetState, NodeId, PublicTargetState, Result, StatusCode, TargetId,
};
use threefs_mgmtd::consensus::{
    Disk, Envelope, FileDisk, Identity, Member, Request, Timing, Writes,
};
use threefs_mgmtd::{
    AdminSecret, ClientSession, Command, Fault, LocalTargets, ManagerClient, ManagerServer,
    NodeAgent, NodeConfig, Replica, ReplicaConfig, RoutingInfo, STORAGE_CONFIG, ServerOptions,
    SessionConfig, SteadyClock, initial_snapshot,
};
use threefs_net::{
    CertificateAuthority, Protection, Role, Security, TcpServer, TcpTransport, Transport,
};
use threefs_proto::services::{
    Adopted, Consensus, GetRoutingChanges, GroupMember, GroupView, Heartbeat, Label, ListSessions,
    Manager, Mutate, RegisterNode, RegisterTarget, RpcRequest, TagClients, TargetReport,
};

const CLUSTER: u64 = 42;
const BUDGET: Duration = Duration::from_secs(20);

struct Cluster {
    root: PathBuf,
    addrs: BTreeMap<NodeId, SocketAddr>,
    running: BTreeMap<NodeId, ManagerServer>,
    options: ServerOptions,
    authority: Option<CertificateAuthority>,
    write_millis: Arc<AtomicUsize>,
}

/// Below the ports that systems give to outgoing connections, so that nobody
/// takes one while its manager is not running. Other test processes start
/// elsewhere.
fn free_addr() -> SocketAddr {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let start = std::process::id() as usize * 101;
    loop {
        let port = 10_000 + (start + NEXT.fetch_add(1, Ordering::Relaxed)) % 20_000;
        let addr = SocketAddr::from(([127, 0, 0, 1], port as u16));
        if TcpListener::bind(addr).is_ok() {
            return addr;
        }
    }
}

/// A disk that can become slow.
struct SlowDisk(FileDisk, Arc<AtomicUsize>);

impl Disk for SlowDisk {
    fn write(&mut self, writes: &Writes) -> Result<()> {
        let millis = self.1.load(Ordering::SeqCst) as u64;
        std::thread::sleep(Duration::from_millis(millis));
        self.0.write(writes)
    }
}

impl Cluster {
    async fn new() -> Result<Self> {
        Self::with(ServerOptions::default()).await
    }

    async fn with(options: ServerOptions) -> Result<Self> {
        Self::create(options, false).await
    }

    /// The certificate of a process, if this cluster has any.
    fn security(&self, role: Role, node: NodeId) -> Result<Security> {
        let Some(authority) = &self.authority else {
            return Ok(Security::trusted_network());
        };
        let identity = threefs_net::Identity { role, node };
        let dir = self.root.join(identity.to_string());
        authority.issue(identity, 1, &dir)?;
        Security::open(&dir, Protection::Encrypted)
    }

    fn client_as(&self, role: Role, node: u32) -> Result<Arc<ManagerClient>> {
        let client = Arc::into_inner(self.client()).unwrap();
        let security = self.security(role, NodeId(node))?;
        Ok(Arc::new(client.with_security(security)))
    }

    async fn create(options: ServerOptions, certified: bool) -> Result<Self> {
        static SERIAL: AtomicUsize = AtomicUsize::new(0);
        let root = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!(
            "cluster-{}-{}",
            std::process::id(),
            SERIAL.fetch_add(1, Ordering::Relaxed)
        ));
        let addrs: BTreeMap<_, _> = (1..=3).map(|id| (NodeId(id), free_addr())).collect();
        let members: BTreeMap<_, _> = addrs
            .iter()
            .map(|(&id, addr)| {
                let member = Member {
                    addr: addr.to_string(),
                    voter: true,
                };
                (id, member)
            })
            .collect();
        let authority = match certified {
            true => Some(CertificateAuthority::create(&root.join("authority"))?),
            false => None,
        };
        let mut cluster = Self {
            root,
            addrs,
            running: BTreeMap::new(),
            options,
            authority,
            write_millis: Arc::default(),
        };
        for id in (1..=3).map(NodeId) {
            cluster.format(id, members.clone())?;
            cluster.start(id).await?;
        }
        Ok(cluster)
    }

    fn format(&self, node: NodeId, members: BTreeMap<NodeId, Member>) -> Result<()> {
        let identity = Identity {
            cluster: CLUSTER,
            node,
        };
        FileDisk::format(&self.dir(node), identity, initial_snapshot(members)?)
    }

    fn dir(&self, id: NodeId) -> PathBuf {
        self.root.join(id.get().to_string())
    }

    async fn start(&mut self, id: NodeId) -> Result<()> {
        let security = self.security(Role::Manager, id)?;
        self.start_with(id, security).await
    }

    async fn start_with(&mut self, id: NodeId, security: Security) -> Result<()> {
        let config = ReplicaConfig {
            timing: Timing {
                heartbeat_micros: 50_000,
                election_micros: 400_000,
            },
            node_timeout_micros: 3_000_000,
            compact_entries: 8,
            ..ReplicaConfig::default()
        };
        let options = ServerOptions {
            security,
            ..self.options.clone()
        };
        // A stopped server may take a moment to release its files.
        let deadline = Instant::now() + BUDGET;
        let opened = loop {
            match FileDisk::open(&self.dir(id)) {
                Err(error)
                    if error.code() == StatusCode::Unavailable && Instant::now() < deadline =>
                {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                result => break result?,
            }
        };
        let (disk, identity, stored) = opened;
        let disk = SlowDisk(disk, Arc::clone(&self.write_millis));
        let replica = Replica::new(identity, stored, disk, config, SteadyClock::default())?;
        let server = ManagerServer::start(replica, self.addrs[&id], options).await?;
        self.running.insert(id, server);
        Ok(())
    }

    fn client(&self) -> Arc<ManagerClient> {
        let seeds = self.addrs.values().map(SocketAddr::to_string).collect();
        Arc::new(ManagerClient::new(NodeId(900), CLUSTER, seeds).unwrap())
    }

    async fn leader(&self) -> NodeId {
        let deadline = Instant::now() + BUDGET;
        loop {
            let active = self
                .running
                .iter()
                .find(|(_, server)| server.replica().status().active);
            if let Some((&id, _)) = active {
                return id;
            }
            assert!(Instant::now() < deadline, "no leader");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        self.running.clear();
        let _ = fs::remove_dir_all(&self.root);
    }
}

/// One target whose disk remembers the chain version across agents.
#[derive(Clone)]
struct OneDisk {
    node: NodeId,
    disk: String,
    adopted: Arc<Mutex<Option<Adopted>>>,
}

impl OneDisk {
    fn new(id: u32) -> Self {
        Self {
            node: NodeId(id),
            disk: format!("disk of {id}"),
            adopted: Arc::default(),
        }
    }
}

impl LocalTargets for OneDisk {
    fn found(&self) -> Result<Vec<RegisterTarget>> {
        Ok(vec![RegisterTarget {
            target: TargetId(self.node.get().into()),
            disk: self.disk.clone(),
            adopted: self.adopted.lock().unwrap().clone(),
            complete: true,
        }])
    }

    fn report(&self, routing: &RoutingInfo) -> Result<Vec<TargetReport>> {
        let target = TargetId(self.node.get().into());
        let Some(state) = routing.targets.get(&target).filter(|t| t.fault.is_none()) else {
            return Ok(Vec::new());
        };
        let Some(chain) = state.chain else {
            return Ok(Vec::new());
        };
        // Like a storage server, leave it alone until an authority is known.
        if routing.recovering.contains_key(&chain) {
            return Ok(Vec::new());
        }
        let version = routing.chains[&chain].version;
        *self.adopted.lock().unwrap() = Some(Adopted { chain, version });
        Ok(vec![TargetReport {
            target,
            chain,
            chain_version: version,
            state: match state.public {
                PublicTargetState::Syncing => LocalTargetState::UpToDate,
                _ if state.local == LocalTargetState::Offline => LocalTargetState::Online,
                _ => state.local,
            },
        }])
    }
}

fn start_agent(client: &Arc<ManagerClient>, local: OneDisk) -> NodeAgent {
    let id = local.node.get();
    let config = NodeConfig {
        node: local.node,
        addr: format!("127.0.0.1:{id}"),
        peer_addr: Some(format!("127.0.0.2:{id}")),
        interval: Duration::from_millis(200),
    };
    NodeAgent::start(Arc::clone(client), config, local)
}

fn agent(client: &Arc<ManagerClient>, id: u32) -> NodeAgent {
    start_agent(client, OneDisk::new(id))
}

async fn until(agent: &NodeAgent, what: &str, ready: impl Fn(&RoutingInfo) -> bool) {
    let mut routing = agent.routing();
    let done = tokio::time::timeout(BUDGET, routing.wait_for(|routing| ready(routing))).await;
    let failed = done.is_err();
    drop(done);
    let (problem, last) = (agent.problem(), agent.routing().borrow().clone());
    assert!(!failed, "{what}: {problem:?} {last:#?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn storage_nodes_keep_serving_through_leader_failovers() -> Result<()> {
    let mut cluster = Cluster::new().await?;
    let client = cluster.client();
    let disks: Vec<_> = (101..=103).map(OneDisk::new).collect();
    let mut agents: Vec<_> = disks
        .iter()
        .map(|disk| start_agent(&client, disk.clone()))
        .collect();
    for agent in &agents {
        until(agent, "registration", |routing| routing.nodes.len() == 3).await;
    }
    let chain = ChainId(1);
    let create = Command::SetChain {
        id: chain,
        targets: (101..=103).map(TargetId).collect(),
    };
    client.apply(&create, BUDGET).await?;

    let serving = |agents: &[NodeAgent]| agents.iter().all(NodeAgent::is_serving);
    let mut versions = Vec::new();
    for _ in 0..3 {
        // Each lease outlasts one failover. Several at once could use it up,
        // so let every node reach the new leader first.
        let deadline = Instant::now() + BUDGET;
        let fresh = Duration::from_millis(1900);
        while !agents.iter().all(|agent| agent.lease_left() > fresh) {
            assert!(Instant::now() < deadline, "no node lease was extended");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let leader = cluster.leader().await;
        cluster.running.remove(&leader);
        let start = Instant::now();
        versions.push(client.apply(&Command::Rotate(chain), BUDGET).await?);
        println!("rotated {:?} after the leader stopped", start.elapsed());
        assert!(serving(&agents), "a failover must not interrupt service");
        cluster.start(leader).await?;
    }
    assert!(versions.is_sorted() && versions[0] < versions[2]);

    // A storage node that stops answers no more, and only then leaves.
    let lost = agents.pop().unwrap();
    let left = lost.lease_left();
    let stopped = Instant::now();
    drop(lost);
    until(&agents[0], "expiry", |routing| {
        !routing.nodes[&NodeId(103)].online
    })
    .await;
    assert!(stopped.elapsed() >= left);
    assert!(serving(&agents));
    agents.push(start_agent(&client, disks[2].clone()));
    until(&agents[0], "return", |routing| {
        routing.targets[&TargetId(103)].public == PublicTargetState::Serving
    })
    .await;

    // Without a majority every lease runs out, and nothing is confirmed.
    let leader = cluster.leader().await;
    cluster.running.retain(|&id, _| id == leader);
    tokio::time::sleep(Duration::from_millis(3000)).await;
    assert!(!agents.iter().any(NodeAgent::is_serving));
    let blocked = client
        .apply(&Command::Rotate(chain), Duration::from_millis(500))
        .await;
    assert!(blocked.is_err());
    for id in (1..=3).map(NodeId).filter(|&id| id != leader) {
        cluster.start(id).await?;
    }
    client.apply(&Command::Rotate(chain), BUDGET).await?;
    let deadline = Instant::now() + BUDGET;
    while !serving(&agents) {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_manager_can_be_replaced_over_the_network() -> Result<()> {
    let mut cluster = Cluster::new().await?;
    let client = cluster.client();
    let agent = agent(&client, 101);
    until(&agent, "registration", |routing| routing.nodes.len() == 1).await;
    // More entries than the log keeps, so that the new one needs a snapshot.
    for _ in 0..12 {
        let request = RegisterNode {
            cluster: CLUSTER,
            node: NodeId(7),
            addr: "h:1".into(),
            peer_addr: None,
            targets: Vec::new(),
        };
        client.call(&request, BUDGET).await?;
    }
    let (old, new) = (cluster.leader().await, NodeId(4));
    cluster.addrs.insert(new, free_addr());
    let member = |voter| {
        Some(Manager {
            node: new,
            addr: cluster.addrs[&new].to_string(),
            voter,
        })
    };
    let (learner, voter) = (member(false), member(true));
    cluster.format(new, BTreeMap::new())?;
    cluster.start(new).await?;
    client.change_manager(new, learner, BUDGET).await?;
    // Retries while the new manager is still behind.
    client.change_manager(new, voter, BUDGET).await?;
    client.change_manager(old, None, BUDGET).await?;
    cluster.running.remove(&old);
    // Any manager may answer, also one that has not heard of the removal yet.
    let deadline = Instant::now() + BUDGET;
    let ids = loop {
        let managers = client.managers(BUDGET).await?;
        let ids: Vec<_> = managers.members.iter().map(|m| m.node).collect();
        if ids.len() == 3 {
            break ids;
        }
        assert!(Instant::now() < deadline, "{ids:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    assert!(ids.contains(&new) && !ids.contains(&old));

    // The new member counts: stop one of the two older ones.
    let other = ids.into_iter().find(|&id| id != new).unwrap();
    cluster.running.remove(&other);
    let routing = client.routing(Default::default(), BUDGET).await?.unwrap();
    assert!(routing.nodes.contains_key(&NodeId(7)));
    let request = RegisterNode {
        cluster: CLUSTER,
        node: NodeId(8),
        addr: "h:2".into(),
        peer_addr: None,
        targets: Vec::new(),
    };
    client.call(&request, BUDGET).await?;
    assert!(agent.is_serving());
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn requests_are_checked_before_they_reach_the_log() -> Result<()> {
    let cluster = Cluster::new().await?;
    let client = cluster.client();
    let code = |result: Result<_>| result.unwrap_err().code();
    let register = |cluster, node, addr: &str| RegisterNode {
        cluster,
        node: NodeId(node),
        addr: addr.into(),
        peer_addr: None,
        targets: Vec::new(),
    };
    let wrong = client.call(&register(1, 5, "a:1"), BUDGET).await;
    assert_eq!(code(wrong.map(|_| ())), StatusCode::InvalidArgument);
    let seeds = cluster.addrs.values().map(SocketAddr::to_string).collect();
    let stranger = ManagerClient::new(NodeId(900), 1, seeds)?;
    let wrong = stranger.routing(Default::default(), BUDGET).await;
    assert_eq!(code(wrong.map(|_| ())), StatusCode::InvalidArgument);
    let first = client.call(&register(CLUSTER, 5, "a:1"), BUDGET).await?;
    let second = client.call(&register(CLUSTER, 5, "a:1"), BUDGET).await?;
    assert!(second.incarnation > first.incarnation);
    let beat = |incarnation| Heartbeat {
        cluster: CLUSTER,
        node: NodeId(5),
        incarnation,
        targets: Vec::new(),
        unreachable: Vec::new(),
    };
    let stale = client.call(&beat(first.incarnation), BUDGET).await;
    assert_eq!(code(stale.map(|_| ())), StatusCode::VersionMismatch);
    let lease = client.call(&beat(second.incarnation), BUDGET).await?;
    assert_eq!(lease.lease_micros, 2_250_000);
    let elsewhere = client
        .call(&register(CLUSTER, 5, "b:1"), Duration::from_millis(300))
        .await;
    // On a busy machine the last attempt may get no answer in time.
    assert!(matches!(
        code(elsewhere.map(|_| ())),
        StatusCode::Unavailable | StatusCode::TimedOut
    ));
    for command in [
        Command::Timeout(NodeId(5)),
        Command::Expire(vec![NodeId(5)]),
        Command::Register(NodeId(6)),
    ] {
        let request = Mutate {
            cluster: CLUSTER,
            expected: None,
            command: serde_json::to_vec(&command).unwrap().into(),
        };
        let refused = client.call(&request, BUDGET).await;
        assert_eq!(code(refused.map(|_| ())), StatusCode::InvalidArgument);
    }
    // Once the node is silent for long enough, another address may take over.
    client.call(&register(CLUSTER, 5, "b:1"), BUDGET).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn swapped_and_rolled_back_disks_are_refused() -> Result<()> {
    let cluster = Cluster::new().await?;
    let client = cluster.client();
    let disks: Vec<_> = (101..=103).map(OneDisk::new).collect();
    let start = |disk: &OneDisk| start_agent(&client, disk.clone());
    let mut agents: Vec<_> = disks.iter().map(start).collect();
    until(&agents[0], "registration", |r| r.targets.len() == 3).await;
    let targets: Vec<_> = (101..=103).map(TargetId).collect();
    let create = Command::SetChain {
        id: ChainId(1),
        targets: targets.clone(),
    };
    client.apply(&create, BUDGET).await?;
    let rotated = client.apply(&Command::Rotate(ChainId(1)), BUDGET).await?;
    for agent in &agents {
        until(agent, "rotation", |r| r.version >= rotated).await;
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let fault = |id: u64, fault| {
        move |r: &RoutingInfo| {
            let target = &r.targets[&TargetId(id)];
            target.fault == Some(fault) && target.local == LocalTargetState::Offline
        }
    };

    // An older copy of the disk, and a new disk in the place of the old one.
    drop(agents.split_off(1));
    let old = disks[1].adopted.lock().unwrap().clone().unwrap();
    let rolled_back = OneDisk {
        adopted: Arc::new(Mutex::new(Some(Adopted {
            version: threefs_core::ChainVersion(old.version.get() - 1),
            ..old
        }))),
        ..disks[1].clone()
    };
    let swapped = OneDisk {
        disk: "new".into(),
        adopted: Arc::default(),
        ..disks[2].clone()
    };
    agents.push(start(&rolled_back));
    agents.push(start(&swapped));
    until(&agents[0], "rollback", fault(102, Fault::RolledBack)).await;
    until(&agents[0], "swap", fault(103, Fault::OtherDisk)).await;
    // The right disk is welcome again.
    drop(agents.remove(1));
    agents.insert(1, start(&disks[1]));
    let serving = |id: u64| {
        move |r: &RoutingInfo| r.targets[&TargetId(id)].public == PublicTargetState::Serving
    };
    until(&agents[0], "right disk", serving(102)).await;
    // Accept the new one the official way.
    for command in [
        Command::SetChain {
            id: ChainId(1),
            targets: targets[..2].to_vec(),
        },
        Command::RemoveTarget(TargetId(103)),
    ] {
        client.apply(&command, BUDGET).await?;
    }
    drop(agents.pop());
    agents.push(start(&swapped));
    until(&agents[0], "new disk", |r| {
        r.targets
            .get(&TargetId(103))
            .is_some_and(|t| t.disk == "new")
    })
    .await;
    client.apply(&create, BUDGET).await?;
    until(&agents[0], "replacement", serving(103)).await;
    let routing = agents[0].routing().borrow().clone();
    let node = &routing.nodes[&NodeId(101)];
    assert_eq!(node.peer_addr.as_deref(), Some("127.0.0.2:101"));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_disabled_node_stops_before_its_chains_move_on() -> Result<()> {
    let cluster = Cluster::new().await?;
    let client = cluster.client();
    let agents: Vec<_> = (101..=102).map(|id| agent(&client, id)).collect();
    until(&agents[0], "registration", |r| r.targets.len() == 2).await;
    let create = Command::SetChain {
        id: ChainId(1),
        targets: vec![TargetId(101), TargetId(102)],
    };
    client.apply(&create, BUDGET).await?;
    client
        .apply(&Command::DisableNode(NodeId(102)), BUDGET)
        .await?;
    until(&agents[0], "expiry", |r| !r.nodes[&NodeId(102)].online).await;
    assert!(!agents[1].is_serving());
    let code = agents[1].problem().map(|error| error.code());
    assert_eq!(code, Some(StatusCode::PermissionDenied));
    client
        .apply(&Command::EnableNode(NodeId(102)), BUDGET)
        .await?;
    until(&agents[0], "return", |r| {
        r.targets[&TargetId(102)].public == PublicTargetState::Serving
    })
    .await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn configuration_reaches_nodes_and_clients_through_a_failover() -> Result<()> {
    let mut cluster = Cluster::new().await?;
    let client = cluster.client();
    let node = agent(&client, 101);
    let set = |kind, current, content: &str| {
        client.set_config(kind, current, content.to_owned(), String::new(), BUDGET)
    };
    assert_eq!(set(STORAGE_CONFIG, 0, "a = 1").await?, 1);
    assert_eq!(set("client", 0, "b = 1").await?, 1);
    let stale = set(STORAGE_CONFIG, 0, "a = 2").await.unwrap_err();
    assert_eq!(stale.code(), StatusCode::VersionMismatch);
    let tag = TagClients {
        cluster: CLUSTER,
        universal: "host-1".into(),
        set: vec![Label {
            key: "rack".into(),
            value: "r1".into(),
        }],
        remove: Vec::new(),
    };
    client.call(&tag, BUDGET).await?;

    let session = SessionConfig {
        client: "client-1".into(),
        start: 1,
        kind: "client".into(),
        universal: "host-1".into(),
        description: "test".into(),
    };
    let session = ClientSession::start(Arc::clone(&client), session);
    let (mut config, mut tags) = (session.config(), session.tags());
    let content = |c: &Option<threefs_proto::services::ConfigInfo>, text: &str| {
        c.as_ref().is_some_and(|c| c.content == text)
    };
    let wait = async {
        config.wait_for(|c| content(c, "b = 1")).await.unwrap();
        tags.wait_for(|tags| tags.get("rack").is_some_and(|v| v == "r1"))
            .await
            .unwrap();
    };
    tokio::time::timeout(BUDGET, wait).await.expect("session");
    let list = ListSessions { cluster: CLUSTER };
    let sessions = client.call(&list, BUDGET).await?;
    assert!(!sessions.complete && sessions.sessions[0].client == "client-1");

    let leader = cluster.leader().await;
    cluster.running.remove(&leader);
    assert_eq!(set(STORAGE_CONFIG, 1, "a = 2").await?, 2);
    let mut config = node.config();
    let wait = config.wait_for(|c| content(c, "a = 2"));
    tokio::time::timeout(BUDGET, wait)
        .await
        .expect("node")
        .unwrap();
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn operators_need_the_admin_secret_if_there_is_one() -> Result<()> {
    let secret = AdminSecret::new(b"correct horse battery")?;
    let mut cluster = Cluster::with(ServerOptions {
        secret: Some(secret.clone()),
        ..ServerOptions::default()
    })
    .await?;
    let plain = cluster.client();
    let admin = Arc::into_inner(cluster.client())
        .unwrap()
        .with_secret(secret);
    let wrong = Arc::into_inner(cluster.client())
        .unwrap()
        .with_secret(AdminSecret::new(b"incorrect horse battery")?);
    let add = Command::AddNode(NodeId(101));
    for client in [&*plain, &wrong] {
        let refused = client.apply(&add, BUDGET).await.unwrap_err();
        assert_eq!(refused.code(), StatusCode::PermissionDenied);
        let refused = client.change_manager(NodeId(3), None, BUDGET).await;
        assert_eq!(refused.unwrap_err().code(), StatusCode::PermissionDenied);
    }
    let node = agent(&plain, 101);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!node.is_serving());
    let leader = cluster.leader().await;
    cluster.running.remove(&leader);
    admin.apply(&add, BUDGET).await?;
    until(&node, "admission", |routing| routing.targets.len() == 1).await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn certificates_decide_who_may_do_what() -> Result<()> {
    let mut cluster = Cluster::create(ServerOptions::default(), true).await?;
    let admin = cluster.client_as(Role::Admin, 1)?;
    let node = agent(&cluster.client_as(Role::Storage, 101)?, 101);
    until(&node, "registration", |routing| routing.targets.len() == 1).await;
    let chain = Command::SetChain {
        id: ChainId(1),
        targets: vec![TargetId(101)],
    };
    let denied = |result: Result<()>| {
        let code = result.unwrap_err().code();
        assert_eq!(code, StatusCode::PermissionDenied);
    };
    let user = cluster.client_as(Role::Client, 1)?;
    let other = cluster.client_as(Role::Storage, 102)?;
    for client in [&user, &other] {
        denied(client.apply(&chain, BUDGET).await.map(drop));
    }
    // One storage node cannot take the lease of another.
    let claim = RegisterNode {
        cluster: CLUSTER,
        node: NodeId(101),
        addr: "host:1".into(),
        peer_addr: None,
        targets: Vec::new(),
    };
    denied(other.call(&claim, BUDGET).await.map(drop));
    // Nor can one manager speak for another.
    let (leader, liar) = (cluster.leader().await, NodeId(77));
    let security = cluster.security(Role::Manager, liar)?;
    let (addr, role) = (cluster.addrs[&leader], Role::Manager);
    let link = TcpTransport::connect_secure(&security, liar, leader, true, role, addr, 1).await?;
    for (from, lies) in [(NodeId(1), true), (liar, false)] {
        let envelope = Envelope {
            cluster: CLUSTER,
            from,
            to: leader,
            term: 0,
            request: Request::Heartbeat { commit: 0 },
        };
        let body = envelope.encode();
        let reply = link
            .call(leader, Consensus { body }.encode_request(1)?)
            .await;
        let refused = reply.is_err_and(|error| error.code() == StatusCode::PermissionDenied);
        assert_eq!(refused, lies);
    }
    // Without a certificate there is no answer at all.
    let stranger = cluster.client().managers(Duration::from_millis(500)).await;
    assert!(stranger.is_err());

    // Everything goes on after a failover.
    let leader = cluster.leader().await;
    cluster.running.remove(&leader);
    admin.apply(&chain, BUDGET).await?;
    until(&node, "chain", |routing| routing.chains.len() == 1).await;
    // A manager does not start with the certificate of another one.
    let wrong = cluster.security(Role::Manager, NodeId(9))?;
    let error = cluster.start_with(leader, wrong).await.unwrap_err();
    assert_eq!(error.code(), StatusCode::InvalidArgument);
    cluster.start(leader).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn old_tables_and_group_views_survive_a_restart_of_all_managers() -> Result<()> {
    let mut cluster = Cluster::new().await?;
    let client = cluster.client();
    let agents: Vec<_> = (101..=102).map(|id| agent(&client, id)).collect();
    until(&agents[0], "registration", |r| r.targets.len() == 2).await;
    let table = threefs_core::ChainTableId(1);
    for id in [1, 2] {
        let chain = Command::SetChain {
            id: ChainId(id),
            targets: vec![TargetId(100 + u64::from(id))],
        };
        client.apply(&chain, BUDGET).await?;
        let chains = (1..=id).map(ChainId).collect();
        client
            .apply(&Command::SetTable { id: table, chains }, BUDGET)
            .await?;
    }
    let view = |epoch, primary| GroupView {
        epoch,
        primary: NodeId(primary),
        members: [1, 2]
            .map(|id| GroupMember {
                node: NodeId(id),
                addr: format!("meta-{id}:9000"),
            })
            .to_vec(),
    };
    assert_eq!(client.group(7, BUDGET).await?, None);
    assert!(!client.replace_group(7, view(2, 1), BUDGET).await?);
    // Of two candidates for one epoch exactly one wins.
    let (a, b) = tokio::join!(
        client.replace_group(7, view(1, 1), BUDGET),
        client.replace_group(7, view(1, 2), BUDGET)
    );
    let (a, b) = (a?, b?);
    assert!(a != b);
    let winner = view(1, if a { 1 } else { 2 });
    assert_eq!(client.group(7, BUDGET).await?, Some(winner));
    let outsider = client.replace_group(7, view(2, 3), BUDGET).await;
    assert_eq!(outsider.unwrap_err().code(), StatusCode::InvalidArgument);
    let version = client.routing(Default::default(), BUDGET).await?.unwrap();
    assert!(client.replace_group(7, view(2, 2), BUDGET).await?);
    let unchanged = client.routing(version.version, BUDGET).await?;
    assert!(unchanged.is_none(), "group changes must not touch routing");

    cluster.running.clear();
    let unknown = client.replace_group(7, view(3, 1), Duration::from_millis(300));
    assert_eq!(unknown.await.unwrap_err().code(), StatusCode::TimedOut);
    for id in (1..=3).map(NodeId) {
        cluster.start(id).await?;
    }
    assert_eq!(client.group(7, BUDGET).await?, Some(view(2, 2)));
    let routing = client.routing(Default::default(), BUDGET).await?.unwrap();
    let table = &routing.tables[&table];
    let at = |version| table.at(threefs_core::ChainTableVersion(version));
    assert_eq!(table.version.get(), 2);
    assert_eq!(at(1), Some(&[ChainId(1)][..]));
    assert_eq!(at(2), Some(&[ChainId(1), ChainId(2)][..]));
    Ok(())
}

fn both_serve(routing: &RoutingInfo) -> bool {
    [101, 102].iter().all(|&id| {
        let target = routing.targets.get(&TargetId(id));
        target.is_some_and(|target| target.public == PublicTargetState::Serving)
    })
}

async fn export_with_a_chain(disks: &[OneDisk]) -> Result<bytes::Bytes> {
    let cluster = Cluster::new().await?;
    let client = cluster.client();
    let start = |disk: &OneDisk| start_agent(&client, disk.clone());
    let agents: Vec<_> = disks.iter().map(start).collect();
    until(&agents[0], "registration", |r| r.targets.len() == 2).await;
    let chain = Command::SetChain {
        id: ChainId(1),
        targets: vec![TargetId(101), TargetId(102)],
    };
    client.apply(&chain, BUDGET).await?;
    // From here on, managers refuse a blank disk in place of these.
    for agent in &agents {
        until(agent, "first use", both_serve).await;
    }
    let config = "a = 1".to_owned();
    client
        .set_config(STORAGE_CONFIG, 0, config, String::new(), BUDGET)
        .await?;
    client.export(BUDGET).await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_large_import_survives_like_any_other_command() -> Result<()> {
    let disks = [101, 102].map(OneDisk::new);
    let export = export_with_a_chain(&disks).await?;
    let mut export: serde_json::Value = serde_json::from_slice(&export).unwrap();
    let nodes = export["routing"]["nodes"].as_object_mut().unwrap();
    for id in 1000..13_000 {
        let addr = format!("{}:{id}", "h".repeat(240));
        let node = serde_json::json!({ "online": true, "addr": addr });
        nodes.insert(id.to_string(), node);
    }
    let export = bytes::Bytes::from(serde_json::to_vec(&export).unwrap());
    assert!(export.len() > 3 << 20);

    let mut cluster = Cluster::new().await?;
    let client = cluster.client();
    client.import(export.clone(), BUDGET).await?;
    // On a busy machine the leader can change meanwhile, and then the client
    // cannot tell whether its own attempt or the first import was in the way.
    let deadline = Instant::now() + BUDGET;
    loop {
        let again = client.import(export.clone(), BUDGET).await.unwrap_err();
        match again.code() {
            StatusCode::InvalidArgument => break,
            StatusCode::TimedOut | StatusCode::Unavailable if Instant::now() < deadline => {}
            _ => return Err(again),
        }
    }
    // It survives like any other command.
    let leader = cluster.leader().await;
    cluster.running.remove(&leader);
    let routing = client.routing(Default::default(), BUDGET).await?.unwrap();
    assert_eq!(routing.nodes.len(), 12_002);
    assert!(routing.recovering.contains_key(&ChainId(1)));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn new_managers_continue_from_an_export() -> Result<()> {
    let disks = [101, 102].map(OneDisk::new);
    let export = export_with_a_chain(&disks).await?;
    let cluster = Cluster::new().await?;
    let client = cluster.client();
    client.import(export, BUDGET).await?;
    let start = |disk: &OneDisk| start_agent(&client, disk.clone());
    let agents: Vec<_> = disks.iter().map(start).collect();
    until(&agents[0], "recovery", both_serve).await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn clients_receive_only_changes_also_from_a_new_leader() -> Result<()> {
    let mut cluster = Cluster::new().await?;
    let (client, fresh) = (cluster.client(), cluster.client());
    let register = |node| RegisterNode {
        cluster: CLUSTER,
        node: NodeId(node),
        addr: format!("host-{node}:1"),
        peer_addr: None,
        targets: Vec::new(),
    };
    for node in 1..=20 {
        client.call(&register(node), BUDGET).await?;
    }
    let ask = |known_version, checksum| GetRoutingChanges {
        cluster: CLUSTER,
        known_version,
        checksum,
    };
    let full = fresh.call(&ask(Default::default(), 0), BUDGET).await?;
    assert_eq!(full.base.get(), 0);
    let held = client.routing(Default::default(), BUDGET).await?.unwrap();
    let again = client.routing(held.version, BUDGET).await?;
    assert!(again.is_none_or(|again| again.version > held.version));

    let leader = cluster.leader().await;
    cluster.running.remove(&leader);
    client.call(&register(21), BUDGET).await?;
    let changes = fresh
        .call(&ask(full.version, full.checksum), BUDGET)
        .await?;
    assert_eq!(changes.base, full.version);
    assert!(changes.snapshot.len() < full.snapshot.len() / 4);
    // A node may go offline between the two requests.
    let (patched, whole) = loop {
        let patched = client.routing(Default::default(), BUDGET).await?.unwrap();
        let whole = cluster.client().routing(Default::default(), BUDGET).await?;
        match whole.unwrap() {
            whole if whole.version == patched.version => break (patched, whole),
            _ => {}
        }
    };
    assert_eq!(patched, whole);
    assert_eq!(whole.nodes.len(), 21);

    // Tables of other managers with the same version are not a base.
    for known in [full.version, changes.version] {
        let other = fresh
            .call(&ask(known, changes.checksum ^ 1), BUDGET)
            .await?;
        assert_eq!(other.base.get(), 0);
        assert!(!other.snapshot.is_empty());
    }
    Ok(())
}

/// During an upgrade, the leader may still be of an older build.
#[tokio::test(flavor = "multi_thread")]
async fn a_client_asks_an_older_manager_for_the_whole_table() -> Result<()> {
    use threefs_proto::services::{GetRoutingInfo, RoutingInfo as Reply};
    for refusal in [StatusCode::Unimplemented, StatusCode::PermissionDenied] {
        let old = TcpServer::bind(free_addr(), move |packet| async move {
            if packet.header.method_id != GetRoutingInfo::METHOD_ID {
                return Err(threefs_core::ThreeFsError::new(refusal, "RPC route"));
            }
            let mut routing = RoutingInfo::default();
            routing.apply(Command::Register(NodeId(1)))?;
            let known = GetRoutingInfo::decode_request(&packet)?.known_version;
            let snapshot = match known == routing.version {
                true => Vec::new(),
                false => serde_json::to_vec(&routing).unwrap(),
            };
            let reply = Reply {
                version: routing.version,
                snapshot: snapshot.into(),
            };
            GetRoutingInfo::encode_response(&packet, Ok(reply))
        })
        .await?;
        let seeds = vec![old.local_addr().to_string()];
        let client = ManagerClient::new(NodeId(900), CLUSTER, seeds)?;
        let routing = client.routing(Default::default(), BUDGET).await?.unwrap();
        assert!(routing.nodes.contains_key(&NodeId(1)));
        assert!(client.routing(routing.version, BUDGET).await?.is_none());
    }
    Ok(())
}

/// The server drops a request at its deadline, also while the command is being
/// written. The other managers must still hear of it.
#[tokio::test(flavor = "multi_thread")]
async fn a_request_that_ends_during_a_disk_write_does_not_stall_the_leader() -> Result<()> {
    let cluster = Cluster::new().await?;
    let client = cluster.client();
    let register = |node| RegisterNode {
        cluster: CLUSTER,
        node: NodeId(node),
        addr: "a:1".into(),
        peer_addr: None,
        targets: Vec::new(),
    };
    client.call(&register(1), BUDGET).await?;
    for node in 2..6 {
        cluster.write_millis.store(80, Ordering::SeqCst);
        let short = client
            .call(&register(node), Duration::from_millis(40))
            .await;
        assert_eq!(short.unwrap_err().code(), StatusCode::TimedOut);
        cluster.write_millis.store(0, Ordering::SeqCst);
        client.call(&register(node), Duration::from_secs(5)).await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn the_status_counts_requests_until_they_have_an_answer() -> Result<()> {
    let cluster = Cluster::new().await?;
    let client = cluster.client();
    let register = |node| RegisterNode {
        cluster: CLUSTER,
        node: NodeId(node),
        addr: "a:1".into(),
        peer_addr: None,
        targets: Vec::new(),
    };
    client.call(&register(1), BUDGET).await?;
    let leader = cluster.leader().await;
    let waiting = || cluster.running[&leader].replica().status().waiting;
    cluster.write_millis.store(100, Ordering::SeqCst);
    let slow = tokio::spawn({
        let (client, request) = (Arc::clone(&client), register(2));
        async move { client.call(&request, Duration::from_millis(40)).await }
    });
    let deadline = Instant::now() + BUDGET;
    while waiting() == 0 {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    // Its caller gives up before the command is written.
    let _ = slow.await.unwrap();
    cluster.write_millis.store(0, Ordering::SeqCst);
    while waiting() != 0 {
        assert!(Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    Ok(())
}
