//! Real managers, disks and sockets in one process.

use std::collections::BTreeMap;
use std::fs;
use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use threefs_core::{ChainId, LocalTargetState, NodeId, Result, StatusCode, TargetId};
use threefs_mgmtd::consensus::{FileDisk, Identity, Member, Timing};
use threefs_mgmtd::{
    Command, ManagerClient, ManagerServer, NodeAgent, NodeConfig, Replica, ReplicaConfig,
    RoutingInfo, SteadyClock, initial_snapshot,
};
use threefs_proto::services::{Heartbeat, Manager, Mutate, RegisterNode, TargetReport};

const CLUSTER: u64 = 42;
const BUDGET: Duration = Duration::from_secs(20);

struct Cluster {
    root: PathBuf,
    addrs: BTreeMap<NodeId, SocketAddr>,
    running: BTreeMap<NodeId, ManagerServer>,
}

fn free_addr() -> SocketAddr {
    let probe = TcpListener::bind("127.0.0.1:0").unwrap();
    probe.local_addr().unwrap()
}

impl Cluster {
    async fn new() -> Result<Self> {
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
        let mut cluster = Self {
            root,
            addrs,
            running: BTreeMap::new(),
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
        let config = ReplicaConfig {
            timing: Timing {
                heartbeat_micros: 50_000,
                election_micros: 400_000,
            },
            node_timeout_micros: 3_000_000,
            compact_entries: 8,
            ..ReplicaConfig::default()
        };
        // A stopped server may take a moment to release its files.
        let deadline = Instant::now() + BUDGET;
        let replica = loop {
            match Replica::open(&self.dir(id), config, SteadyClock::default()) {
                Err(error)
                    if error.code() == StatusCode::Unavailable && Instant::now() < deadline =>
                {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                result => break result?,
            }
        };
        let server = ManagerServer::start(replica, self.addrs[&id]).await?;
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

fn agent(client: &Arc<ManagerClient>, id: u32) -> NodeAgent {
    let node = NodeId(id);
    let config = NodeConfig {
        node,
        addr: format!("127.0.0.1:{id}"),
        targets: vec![TargetId(id.into())],
        interval: Duration::from_millis(200),
    };
    NodeAgent::start(Arc::clone(client), config, move |routing| {
        let mine = routing.targets.iter().filter(|(_, t)| t.node == node);
        mine.filter_map(|(&target, state)| {
            let chain = state.chain?;
            Some(TargetReport {
                target,
                chain,
                chain_version: routing.chains[&chain].version,
                state: match state.public {
                    threefs_core::PublicTargetState::Syncing => LocalTargetState::UpToDate,
                    _ if state.local == LocalTargetState::Offline => LocalTargetState::Online,
                    _ => state.local,
                },
            })
        })
        .collect()
    })
}

async fn until(agent: &NodeAgent, what: &str, ready: impl Fn(&RoutingInfo) -> bool) {
    let mut routing = agent.routing();
    let done = tokio::time::timeout(BUDGET, routing.wait_for(|routing| ready(routing))).await;
    assert!(done.is_ok(), "{what}: {:?}", agent.problem());
}

#[tokio::test(flavor = "multi_thread")]
async fn storage_nodes_keep_serving_through_leader_failovers() -> Result<()> {
    let mut cluster = Cluster::new().await?;
    let client = cluster.client();
    let mut agents: Vec<_> = (101..=103).map(|id| agent(&client, id)).collect();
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
    agents.push(agent(&client, 103));
    until(&agents[0], "return", |routing| {
        routing.targets[&TargetId(103)].public == threefs_core::PublicTargetState::Serving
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
    let managers = client.managers(BUDGET).await?;
    let ids: Vec<_> = managers.members.iter().map(|m| m.node).collect();
    assert_eq!(ids.len(), 3);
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
        targets: Vec::new(),
    };
    let wrong = client.call(&register(1, 5, "a:1"), BUDGET).await;
    assert_eq!(code(wrong.map(|_| ())), StatusCode::InvalidArgument);
    let first = client.call(&register(CLUSTER, 5, "a:1"), BUDGET).await?;
    let second = client.call(&register(CLUSTER, 5, "a:1"), BUDGET).await?;
    assert!(second.incarnation > first.incarnation);
    let beat = |incarnation| Heartbeat {
        cluster: CLUSTER,
        node: NodeId(5),
        incarnation,
        targets: Vec::new(),
    };
    let stale = client.call(&beat(first.incarnation), BUDGET).await;
    assert_eq!(code(stale.map(|_| ())), StatusCode::VersionMismatch);
    let lease = client.call(&beat(second.incarnation), BUDGET).await?;
    assert_eq!(lease.lease_micros, 2_250_000);
    let elsewhere = client
        .call(&register(CLUSTER, 5, "b:1"), Duration::from_millis(300))
        .await;
    assert_eq!(code(elsewhere.map(|_| ())), StatusCode::Unavailable);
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
