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
use threefs_core::{ChainVersion, ChunkId, NodeId, Result, StatusCode, TargetId, ThreeFsError};
use threefs_mgmtd::consensus::{FileDisk, Identity, Member, Timing};
use threefs_mgmtd::{
    Command, ManagerClient, ManagerServer, Replica, ReplicaConfig, ServerOptions, SteadyClock,
    initial_snapshot,
};
use threefs_proto::services::{ChainEpoch, WriteChunk};
use threefs_storage::{
    ChainRoute, ClientConfig, ManagedMembership, RouteSource, StorageClient, StorageServer,
    format_target,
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
    client: Arc<ManagerClient>,
    routes: Arc<ManagedMembership>,
    storage: StorageClient<ManagedMembership>,
    servers: BTreeMap<u32, StorageServer<ManagedMembership>>,
    _manager: ManagerServer,
}

impl Drop for Site {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

impl Site {
    async fn new(name: &str, nodes: u32) -> Result<Self> {
        let root = scratch(name);
        let dir = root.join("manager");
        let identity = Identity {
            cluster: CLUSTER,
            node: NodeId(1),
        };
        let listen = SocketAddr::from(([127, 0, 0, 1], node_port(0)));
        let member = Member {
            addr: listen.to_string(),
            voter: true,
        };
        let members = BTreeMap::from([(NodeId(1), member)]);
        FileDisk::format(&dir, identity, initial_snapshot(members)?)?;
        let config = ReplicaConfig {
            timing: Timing {
                heartbeat_micros: 50_000,
                election_micros: 400_000,
            },
            node_timeout_micros: 2_000_000,
            ..ReplicaConfig::default()
        };
        let replica = Replica::open(&dir, config, SteadyClock::default())?;
        let manager = ManagerServer::start(replica, listen, ServerOptions::default()).await?;
        let client = Arc::new(ManagerClient::new(
            NodeId(900),
            CLUSTER,
            vec![listen.to_string()],
        )?);
        let routes = Arc::new(ManagedMembership::new(Arc::clone(&client)));
        let mut site = Self {
            root,
            storage: StorageClient::new(Arc::clone(&routes), ClientConfig::default())?,
            routes,
            client,
            servers: BTreeMap::new(),
            _manager: manager,
        };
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

    fn path(&self, node: u32) -> PathBuf {
        self.root.join(node.to_string())
    }

    async fn try_start(&self, node: u32) -> Result<StorageServer<ManagedMembership>> {
        let mut config = config(&self.root, node, true);
        // Another address would have to wait for the old lease.
        config.client.set_port(node_port(node));
        config.peer.set_port(node_port(node) + 1);
        config.advertise = Some((config.client, config.peer));
        let membership = Arc::new(ManagedMembership::new(Arc::clone(&self.client)));
        StorageServer::start(config, membership, Arc::new(SteadyClock::default())).await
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

fn at(route: &ChainRoute) -> ChainEpoch {
    ChainEpoch {
        chain: CHAIN,
        version: route.version,
    }
}

/// Below the usual ephemeral range, and different for parallel processes.
fn node_port(node: u32) -> u16 {
    10_000 + (std::process::id() % 2000) as u16 * 10 + node as u16 * 2
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn servers_follow_the_managers_through_failover_and_return() -> Result<()> {
    let mut site = Site::new("managed", 3).await?;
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
