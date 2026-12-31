//! Time from the loss of the leader to the next committed command, and the
//! cost of commands and heartbeats, for three managers on this machine with
//! default timing. Arguments: DIRECTORY [ROUNDS] [CALLERS] [SECONDS]
//! [CERTIFICATES], where 1 also secures every connection.

use std::collections::BTreeMap;
use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::time::{Duration, Instant};

use threefs_core::{NodeId, Result, StatusCode};
use threefs_mgmtd::consensus::{FileDisk, Identity, Member};
use threefs_mgmtd::{
    ManagerClient, ManagerServer, Replica, ReplicaConfig, ServerOptions, SteadyClock,
    initial_snapshot,
};
use threefs_net::{CertificateAuthority, Protection, Role, Security};
use threefs_proto::services::{Heartbeat, RegisterNode};

const CLUSTER: u64 = 1;
const BUDGET: Duration = Duration::from_secs(60);

/// The processes of one cluster, with certificates if there is an authority.
struct Site {
    root: PathBuf,
    addrs: BTreeMap<NodeId, SocketAddr>,
    authority: Option<CertificateAuthority>,
}

impl Site {
    fn security(&self, role: Role, node: NodeId) -> Result<Security> {
        let Some(authority) = &self.authority else {
            return Ok(Security::trusted_network());
        };
        let identity = threefs_net::Identity { role, node };
        let dir = self.root.join(identity.to_string());
        authority.issue(identity, 1, &dir)?;
        Security::open(&dir, Protection::Encrypted)
    }

    fn client(&self, node: u32) -> Result<ManagerClient> {
        let (node, seeds) = (NodeId(node), self.addrs.values());
        let seeds = seeds.map(SocketAddr::to_string).collect();
        let security = self.security(Role::Storage, node)?;
        Ok(ManagerClient::new(node, CLUSTER, seeds)?.with_security(security))
    }
}

async fn start(site: &Site, id: NodeId) -> Result<ManagerServer> {
    let (root, addr) = (&site.root, site.addrs[&id]);
    let dir = root.join(id.get().to_string());
    let replica = loop {
        match Replica::open(&dir, ReplicaConfig::default(), SteadyClock::default()) {
            // The files of a stopped manager are released a little later.
            Err(error) if error.code() == StatusCode::Unavailable => {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            result => break result?,
        }
    };
    let options = ServerOptions {
        security: site.security(Role::Manager, id)?,
        ..ServerOptions::default()
    };
    ManagerServer::start(replica, addr, options).await
}

fn register(node: u32) -> RegisterNode {
    RegisterNode {
        cluster: CLUSTER,
        node: NodeId(node),
        addr: "host:1".into(),
        peer_addr: None,
        targets: Vec::new(),
    }
}

fn report(name: &str, mut samples: Vec<Duration>, elapsed: Duration) {
    samples.sort_unstable();
    let at = |percent: usize| samples[(samples.len() - 1) * percent / 100];
    println!(
        "{name}: n={} rate={:.0}/s p50={:?} p99={:?} max={:?}",
        samples.len(),
        samples.len() as f64 / elapsed.as_secs_f64(),
        at(50),
        at(99),
        at(100),
    );
}

async fn load(
    site: &Site,
    callers: u32,
    length: Duration,
    durable: bool,
) -> Result<(Vec<Duration>, Duration)> {
    let clients: Vec<_> = (1000..1000 + callers)
        .map(|node| Ok((node, site.client(node)?)))
        .collect::<Result<_>>()?;
    let begin = Instant::now();
    let tasks: Vec<_> = clients
        .into_iter()
        .map(|(node, client)| {
            tokio::spawn(async move {
                let first = client.call(&register(node), BUDGET).await?;
                let mut samples = Vec::new();
                while begin.elapsed() < length {
                    let start = Instant::now();
                    if durable {
                        client.call(&register(node), BUDGET).await?;
                    } else {
                        let beat = Heartbeat {
                            cluster: CLUSTER,
                            node: NodeId(node),
                            incarnation: first.incarnation,
                            targets: Vec::new(),
                            unreachable: Vec::new(),
                        };
                        client.call(&beat, BUDGET).await?;
                    }
                    samples.push(start.elapsed());
                }
                Ok::<_, threefs_core::ThreeFsError>(samples)
            })
        })
        .collect();
    let mut samples = Vec::new();
    for task in tasks {
        samples.extend(task.await.expect("caller panicked")?);
    }
    Ok((samples, begin.elapsed()))
}

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let root = PathBuf::from(args.next().expect("DIRECTORY"));
    let mut number = |default| {
        args.next()
            .map_or(default, |value| value.parse().expect("a number"))
    };
    let (rounds, callers, seconds) = (number(15), number(16), number(5));
    let authority = match number(0) {
        0 => None,
        _ => Some(CertificateAuthority::create(&root.join("authority"))?),
    };

    let probes: Vec<_> = (0..3)
        .map(|_| TcpListener::bind("127.0.0.1:0"))
        .collect::<std::io::Result<_>>()?;
    let mut addrs = BTreeMap::new();
    for (id, probe) in (1..).map(NodeId).zip(&probes) {
        addrs.insert(id, probe.local_addr()?);
    }
    drop(probes);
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
    let site = Site {
        root,
        addrs,
        authority,
    };
    let mut running = BTreeMap::new();
    for &node in site.addrs.keys() {
        let identity = Identity {
            cluster: CLUSTER,
            node,
        };
        let dir = site.root.join(node.get().to_string());
        FileDisk::format(&dir, identity, initial_snapshot(members.clone())?)?;
        running.insert(node, start(&site, node).await?);
    }
    let client = site.client(1)?;
    client.call(&register(1), BUDGET).await?;

    let length = Duration::from_secs(seconds);
    for (name, count, durable) in [
        ("commands, 1 caller", 1, true),
        ("commands, all callers", callers as u32, true),
        ("heartbeats, all callers", callers as u32, false),
    ] {
        let (samples, elapsed) = load(&site, count, length, durable).await?;
        report(name, samples, elapsed);
    }

    let begin = Instant::now();
    let mut samples = Vec::new();
    for _ in 0..rounds {
        let leader = client.managers(BUDGET).await?.leader.expect("a leader");
        running.remove(&leader);
        let start_time = Instant::now();
        client.call(&register(1), BUDGET).await?;
        samples.push(start_time.elapsed());
        running.insert(leader, start(&site, leader).await?);
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    report("failover", samples, begin.elapsed());
    Ok(())
}
