//! Many clients on real connections, each of which needs the new routing
//! table after a change. The managers are separate processes on this machine.
//! Shows how long the slowest client waits, how much work each manager has,
//! and how long a heartbeat takes meanwhile.
//! Arguments: DIRECTORY [CLIENTS] [CHAINS] [CHANGES] [whole|changes]

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::path::Path;
use std::process::{Child, Command as Process, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use threefs_core::{ChainId, NodeId, Result, RoutingInfoVersion, TargetId};
use threefs_mgmtd::consensus::{FileDisk, Identity, Member};
use threefs_mgmtd::{
    Command, ManagerClient, ManagerServer, Replica, ReplicaConfig, ServerOptions, SteadyClock,
    initial_snapshot,
};
use threefs_proto::services::{GetRoutingChanges, Heartbeat, RegisterNode, RegisterTarget};

const CLUSTER: u64 = 1;
const BUDGET: Duration = Duration::from_secs(60);
const NODES: u32 = 3;

async fn manager(dir: &str, addr: &str) -> Result<()> {
    let replica = Replica::open(
        Path::new(dir),
        ReplicaConfig::default(),
        SteadyClock::default(),
    )?;
    let addr = addr.parse().expect("an address");
    let server = ManagerServer::start(replica, addr, ServerOptions::default()).await?;
    println!("ready");
    std::io::stdout().flush()?;
    Err(server.failed().await)
}

/// Stops the process when dropped.
struct Running(Child);

impl Running {
    /// Processor time so far, in clock ticks of 10 ms.
    fn ticks(&self) -> u64 {
        let stat = std::fs::read_to_string(format!("/proc/{}/stat", self.0.id()));
        let stat = stat.unwrap_or_default();
        let fields = stat.rsplit(')').next().unwrap_or_default();
        let fields = fields.split_whitespace().skip(11).take(2);
        fields.filter_map(|ticks| ticks.parse::<u64>().ok()).sum()
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn spread(mut samples: Vec<Duration>) -> String {
    samples.sort_unstable();
    let at = |percent: usize| samples[(samples.len() - 1) * percent / 100];
    format!("p50={:?} p99={:?} max={:?}", at(50), at(99), at(100))
}

fn registration(node: u32, chains: u32) -> RegisterNode {
    RegisterNode {
        cluster: CLUSTER,
        node: NodeId(node),
        addr: format!("storage-{node}.example:8000"),
        peer_addr: None,
        targets: (1..=chains)
            .map(|chain| RegisterTarget {
                target: TargetId(u64::from(node) * 1_000_000 + u64::from(chain)),
                disk: format!("{chain:032x}"),
                adopted: None,
                complete: false,
            })
            .collect(),
    }
}

/// Keep the storage nodes alive, and return the time of each heartbeat.
async fn beat(
    client: Arc<ManagerClient>,
    nodes: Vec<(u32, u64)>,
    mut stop: tokio::sync::watch::Receiver<bool>,
) -> Result<Vec<Duration>> {
    let mut samples = Vec::new();
    while !*stop.borrow_and_update() {
        for &(node, incarnation) in &nodes {
            let request = Heartbeat {
                cluster: CLUSTER,
                node: NodeId(node),
                incarnation,
                targets: Vec::new(),
                unreachable: Vec::new(),
            };
            let start = Instant::now();
            client.call(&request, BUDGET).await?;
            samples.push(start.elapsed());
        }
        let _ = tokio::time::timeout(Duration::from_millis(20), stop.changed()).await;
    }
    Ok(samples)
}

/// Bytes that went over the loopback interface, as all processes run here.
fn loopback() -> std::io::Result<u64> {
    let devices = std::fs::read_to_string("/proc/net/dev")?;
    let line = devices
        .lines()
        .find_map(|line| line.trim().strip_prefix("lo:"));
    let bytes = line.and_then(|line| line.split_whitespace().next()?.parse().ok());
    bytes.ok_or_else(|| std::io::Error::other("no loopback statistics"))
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if let [op, dir, addr] = &args[..]
        && op == "manager"
    {
        return manager(dir, addr).await;
    }
    let root = Path::new(args.first().expect("DIRECTORY"));
    let number = |index: usize, default| {
        args.get(index)
            .map_or(default, |value| value.parse().expect("a number"))
    };
    let (count, chains, changes) = (number(1, 3000), number(2, 1000), number(3, 10));
    // `whole` and `changes` ask for that form and do not decode the reply, as
    // real clients do that on their own machines.
    let whole = match args.get(4).map(String::as_str) {
        None => None,
        Some("whole") => Some(true),
        Some("changes") => Some(false),
        Some(_) => panic!("the form is `whole` or `changes`"),
    };

    let probes: Vec<_> = (0..3)
        .map(|_| TcpListener::bind("127.0.0.1:0"))
        .collect::<std::io::Result<_>>()?;
    let mut members = BTreeMap::new();
    for (id, probe) in (1..).map(NodeId).zip(&probes) {
        let addr = probe.local_addr()?.to_string();
        members.insert(id, Member { addr, voter: true });
    }
    drop(probes);
    let mut running = BTreeMap::new();
    for (&node, member) in &members {
        let dir = root.join(node.get().to_string());
        let identity = Identity {
            cluster: CLUSTER,
            node,
        };
        FileDisk::format(&dir, identity, initial_snapshot(members.clone())?)?;
        let mut child = Process::new(std::env::current_exe()?)
            .arg("manager")
            .arg(dir)
            .arg(&member.addr)
            .stdout(Stdio::piped())
            .spawn()?;
        let mut line = String::new();
        BufReader::new(child.stdout.take().expect("piped")).read_line(&mut line)?;
        running.insert(node, Running(child));
    }
    let seeds: Vec<_> = members.values().map(|member| member.addr.clone()).collect();
    let connect = |node| ManagerClient::new(NodeId(node), CLUSTER, seeds.clone());

    let admin = Arc::new(connect(1)?);
    let mut nodes = Vec::new();
    for node in 1..=NODES {
        let reply = admin.call(&registration(node, chains), BUDGET).await?;
        nodes.push((node, reply.incarnation));
    }
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let warm = tokio::spawn(beat(Arc::clone(&admin), nodes.clone(), stopped));
    for chain in 1..=chains {
        let targets =
            (1..=NODES).map(|node| TargetId(u64::from(node) * 1_000_000 + u64::from(chain)));
        let command = Command::SetChain {
            id: ChainId(chain),
            targets: targets.collect(),
        };
        admin.apply(&command, BUDGET).await?;
    }
    stop.send_replace(true);
    warm.await.expect("heartbeats")?;

    // Every client holds its connections from here on.
    let start = Instant::now();
    let mut tasks = tokio::task::JoinSet::new();
    for index in 0..count {
        let client = connect(10_000 + index)?;
        tasks.spawn(async move {
            let routing = client.routing(Default::default(), BUDGET).await?;
            let version = routing.expect("a table").version;
            let mut checksum = 0;
            if whole.is_some() {
                let request = GetRoutingChanges {
                    cluster: CLUSTER,
                    known_version: RoutingInfoVersion(0),
                    checksum: 0,
                };
                checksum = client.call(&request, BUDGET).await?.checksum;
            }
            Ok::<_, threefs_core::ThreeFsError>((client, version, checksum))
        });
    }
    let mut clients = Vec::new();
    while let Some(client) = tasks.join_next().await {
        clients.push(client.expect("client")?);
    }
    println!(
        "{count} clients connected and ready in {:?}",
        start.elapsed()
    );
    let leader = admin.managers(BUDGET).await?.leader.expect("a leader");
    let table =
        serde_json::to_vec(&admin.routing(Default::default(), BUDGET).await?.as_deref()).unwrap();
    println!("routing table: {} KiB of JSON", table.len() / 1024);

    let (stop, stopped) = tokio::sync::watch::channel(false);
    let beats = tokio::spawn(beat(Arc::new(connect(2)?), nodes, stopped));
    let ticks = |running: &BTreeMap<NodeId, Running>| -> BTreeMap<NodeId, u64> {
        running
            .iter()
            .map(|(&id, child)| (id, child.ticks()))
            .collect()
    };
    let (before, sent) = (ticks(&running), loopback()?);
    let (mut all, mut last) = (Vec::new(), Vec::new());
    for change in 0..changes {
        let chain = ChainId(change % chains + 1);
        let target = admin.apply(&Command::Rotate(chain), BUDGET).await?;
        let start = Instant::now();
        for (client, known, checksum) in std::mem::take(&mut clients) {
            tasks.spawn(async move {
                if let Some(whole) = whole {
                    let request = GetRoutingChanges {
                        cluster: CLUSTER,
                        known_version: known,
                        checksum: if whole { 0 } else { checksum },
                    };
                    let reply = client.call(&request, BUDGET).await?;
                    assert_eq!(reply.base.get() == 0, whole);
                    return Ok((client, reply.version, reply.checksum));
                }
                let next = client.routing(known, BUDGET).await?.expect("a newer table");
                assert!(next.version >= target, "an outdated table");
                Ok((client, next.version, 0))
            });
        }
        while let Some(client) = tasks.join_next().await {
            clients.push(client.expect("client")?);
            all.push(start.elapsed());
        }
        last.push(start.elapsed());
    }
    let after = ticks(&running);
    let sent = (loopback()? - sent) / u64::from(changes) / 1024;
    stop.send_replace(true);
    println!("client has the new table: {}", spread(all));
    println!("transferred for each change: {sent} KiB, including heartbeats");
    println!("all clients have it: {}", spread(last));
    println!(
        "heartbeat meanwhile: {}",
        spread(beats.await.expect("heartbeats")?)
    );
    for (id, ticks) in after {
        let role = if id == leader { "leader" } else { "follower" };
        let used = (ticks - before[&id]) as f64 / 100.0 / f64::from(changes);
        println!("manager {id} ({role}): {used:.3} CPU s per change");
    }
    Ok(())
}
