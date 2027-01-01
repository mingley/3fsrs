//! Metadata server command.

use std::collections::{BTreeMap, HashMap};
use std::io::Write;
use std::net::SocketAddr;
use std::path::Path;
use std::str::FromStr;
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

use crate::auth::{security, server_security};
use crate::metrics;
use threefs_client::fs::StoredFiles;
use threefs_client::{Cluster, ClusterConfig};
use threefs_core::{
    ChainTableId, ChainTableVersion, NodeId, Result, RoutingInfoVersion, StatusCode, ThreeFsError,
};
use threefs_meta::{
    Arbiter, ChainTables, FixedChains, KvStatus, LogEnd, LogOptions, MetaServer, MetaStore,
    NoStorage, PartitionedKv, Replica, ReplicaOptions, StoreOptions, SystemClock, TcpPeers, View,
    log_end, recovered_view,
};
use threefs_mgmtd::{ManagerClient, RoutingInfo};
use threefs_net::Role;
use threefs_proto::services::{DEFAULT_CHUNK, GroupMember, GroupView, Layout};
use threefs_storage::ClientConfig;
use tokio::runtime::Builder;

const USAGE: &str = "\
Usage: threefs meta format MANAGERS ID=ADDR
       threefs meta run ID DIR SERVERS MANAGERS TABLE [STRIPE [CHUNK]]
                        [--removal-delay SECONDS] [--memory MIB]
       threefs meta show MANAGERS
       threefs meta inspect DIR
       threefs meta recover MANAGERS ID=ADDR DIR [--accept-loss]
       threefs meta serve DIR ADDR CHAINS [STRIPE [CHUNK]] [--memory MIB]

Serve file system metadata from DIR on ADDR, such as 127.0.0.1:7000. New files
use up to STRIPE chains of a chain table, and chunks of CHUNK bytes. An existing
DIR keeps its default table, stripe and chunk size. One process serves a DIR.
Metadata stays in memory up to MIB, or half of the machine's memory. What does
not fit is read from DIR when needed, so DIR should be on a fast disk.

Run is one of several servers that hold the same metadata. SERVERS lists all of
them as ID=ADDR, separated by commas, the same for each. A change counts once
every active copy has it on disk. With two or more servers it needs two copies.
If the primary fails, another one takes over within seconds. Clients have to try
the servers in turn, as only the primary answers them.

MANAGERS is a comma-separated list of manager addresses. They record who is
primary. Format makes that record, once in the life of a cluster, and names the
server that starts first. Its TABLE must exist by then. Show prints the primary
and the active copies.

If the managers lost that record, because they were formatted anew or restored
from an old state, servers with data refuse to start. Do not use format then.
First give the managers the same chain tables as before, as files refer to
their versions. Stop all metadata servers and run inspect on each DIR. The
greatest epoch, and among equal ones the greatest position, has every confirmed
change. Recover on that machine makes its server the primary. The others then
copy from it when they start.

If all newer copies are lost and DIR is an older one, such as a backup, recover
refuses. With --accept-loss it goes on, and every later change is gone for good.
Other servers then replace newer copies that they may still have. Restart all
mounts afterwards.

Serve is a single copy for local development, and assumes a table 1 of CHAINS
chains that never changes.

The service trusts the user in each request. Without certificates it also trusts
everyone who can reach ADDR, and encrypts nothing, see threefs auth --help. Run
needs the certificate of its ID, and format that of an admin.

The primary of run also removes the data of deleted files from the storage
servers, SECONDS after the last name is gone, or 300. A reader that has the file
open can go on for that long. Serve has no storage. There the data stays, and a
request that needs a stored length fails with Unavailable.";

const TABLE: ChainTableId = ChainTableId(1);
const PARTITIONS: usize = 256;
const MAINTENANCE: Duration = Duration::from_secs(10);
const REFRESH: Duration = Duration::from_secs(2);
const BUDGET: Duration = Duration::from_secs(30);
/// The managers can keep views for several groups. This is the only one.
const GROUP: u64 = 1;
/// Limits one call about the view. The replica repeats it as needed.
const VIEW_BUDGET: Duration = Duration::from_secs(5);
/// Limits one storage operation. Background work repeats what failed.
const STORAGE_BUDGET: Duration = Duration::from_secs(10);
/// Storage calls in flight for one file.
const STORAGE_CALLS: usize = 16;

fn invalid(message: &str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, message)
}

fn number<T: FromStr>(value: &str, field: &str) -> Result<T> {
    value
        .parse()
        .map_err(|_| invalid(&format!("invalid {field}")))
}

/// The current chain tables of a cluster. They stay in use while no manager
/// answers. That is safe, because a table version never changes.
#[derive(Clone, Default)]
struct RoutedChains(Arc<RwLock<BTreeMap<ChainTableId, (ChainTableVersion, u32)>>>);

impl ChainTables for RoutedChains {
    fn table(&self, id: ChainTableId) -> Option<(ChainTableVersion, u32)> {
        let tables = self.0.read().unwrap_or_else(PoisonError::into_inner);
        tables.get(&id).copied()
    }
}

impl RoutedChains {
    fn install(&self, routing: &RoutingInfo) {
        let tables = routing.tables.iter().map(|(id, table)| {
            let chains = u32::try_from(table.chains.len()).unwrap_or(u32::MAX);
            (*id, (table.version, chains))
        });
        let tables = tables.collect();
        *self.0.write().unwrap_or_else(PoisonError::into_inner) = tables;
    }

    /// Returns with the first routing, and then follows it in the background
    /// for as long as the runtime runs.
    async fn follow(client: Arc<ManagerClient>) -> Result<Self> {
        let chains = Self::default();
        let mut version = RoutingInfoVersion(0);
        if let Some(routing) = client.routing(version, BUDGET).await? {
            version = routing.version;
            chains.install(&routing);
        }
        let follower = chains.clone();
        tokio::spawn(async move {
            let mut known = None;
            loop {
                tokio::time::sleep(REFRESH).await;
                let error = match client.routing(version, BUDGET).await {
                    Ok(Some(routing)) if routing.version > version => {
                        version = routing.version;
                        follower.install(&routing);
                        None
                    }
                    Ok(_) => None,
                    Err(error) => Some(error),
                };
                if error != known {
                    match &error {
                        Some(error) => eprintln!("chain tables may be out of date: {error}"),
                        None => eprintln!("chain tables are up to date"),
                    }
                    known = error;
                }
            }
        });
        Ok(chains)
    }
}

async fn connect(managers: &str) -> Result<Arc<ManagerClient>> {
    let managers = managers.split(',').map(str::to_owned).collect();
    let client = ManagerClient::discover(security()?, NodeId(0), managers, BUDGET).await?;
    Ok(Arc::new(client))
}

/// The view of the metadata servers, as the managers keep it.
struct ManagedView {
    client: Arc<ManagerClient>,
    servers: HashMap<NodeId, SocketAddr>,
}

fn no_view() -> ThreeFsError {
    ThreeFsError::new(
        StatusCode::NotFound,
        "the managers have no record of a metadata primary. Use threefs meta format for a new \
         cluster, and threefs meta recover if there is metadata already",
    )
}

impl Arbiter for ManagedView {
    async fn view(&self) -> Result<View> {
        let view = self.client.group(GROUP, VIEW_BUDGET).await?;
        let view = view.ok_or_else(no_view)?;
        Ok(View {
            epoch: view.epoch,
            primary: view.primary,
            members: view.members.into_iter().map(|m| m.node).collect(),
        })
    }

    async fn replace(&self, next: View) -> Result<bool> {
        let members = next.members.into_iter().map(|node| {
            let addr = self.servers.get(&node).ok_or_else(|| {
                invalid(&format!("SERVERS does not list active server {}", node.0))
            })?;
            let addr = addr.to_string();
            Ok(GroupMember { node, addr })
        });
        let view = GroupView {
            epoch: next.epoch,
            primary: next.primary,
            members: members.collect::<Result<_>>()?,
        };
        self.client.replace_group(GROUP, view, VIEW_BUDGET).await
    }
}

/// Parse `ID=ADDR`.
fn server(value: &str) -> Result<(NodeId, SocketAddr)> {
    let (id, addr) = value
        .split_once('=')
        .ok_or_else(|| invalid("expected a metadata server as ID=ADDR"))?;
    match number(id, "ID")? {
        0 => Err(invalid("ID must not be zero")),
        id => Ok((NodeId(id), number(addr, "ADDR")?)),
    }
}

async fn format(managers: &str, first: &str, out: &mut impl Write) -> Result<()> {
    let (node, addr) = server(first)?;
    let view = GroupView {
        epoch: 1,
        primary: node,
        members: vec![GroupMember {
            node,
            addr: addr.to_string(),
        }],
    };
    let client = connect(managers).await?;
    if !client.replace_group(GROUP, view, BUDGET).await? {
        return Err(ThreeFsError::new(
            StatusCode::AlreadyExists,
            "the managers already have a record of the metadata servers",
        ));
    }
    writeln!(out, "metadata server {} starts as primary", node.0)?;
    Ok(())
}

/// Replace a record that is older than the copy in `dir`.
async fn recover(
    managers: &str,
    first: &str,
    dir: &Path,
    accept_loss: bool,
    out: &mut impl Write,
) -> Result<()> {
    let (node, addr) = server(first)?;
    let client = connect(managers).await?;
    let end = log_end(dir, Some(client.cluster()))?;
    let recorded = client.group(GROUP, BUDGET).await?;
    let recorded = recorded.map_or(0, |view| view.epoch);
    if recorded >= end.epoch && !accept_loss {
        return Err(ThreeFsError::new(
            StatusCode::AlreadyExists,
            format!(
                "the managers know epoch {recorded}, and this copy ends in epoch {} at position {}. \
                 If its server is the primary, just start it. If every newer copy is lost, \
                 add --accept-loss to go on without the changes that this one lacks",
                end.epoch, end.position
            ),
        ));
    }
    let newest = LogEnd {
        epoch: end.epoch.max(recorded),
        ..end
    };
    let view = recovered_view(node, newest);
    let members = vec![GroupMember {
        node,
        addr: addr.to_string(),
    }];
    let view = GroupView {
        epoch: view.epoch,
        primary: node,
        members,
    };
    if !client.replace_group(GROUP, view, BUDGET).await? {
        return Err(ThreeFsError::new(
            StatusCode::TransactionConflict,
            "the record of the metadata servers changed meanwhile",
        ));
    }
    writeln!(
        out,
        "metadata server {} starts as primary from epoch={} position={}",
        node.0, end.epoch, end.position
    )?;
    Ok(())
}

async fn show(managers: &str, out: &mut impl Write) -> Result<()> {
    let client = connect(managers).await?;
    let view = client.group(GROUP, BUDGET).await?.ok_or_else(no_view)?;
    writeln!(out, "epoch={}", view.epoch)?;
    for member in view.members {
        let role = if member.node == view.primary {
            "primary"
        } else {
            "backup"
        };
        writeln!(out, "{}={} {role}", member.node.0, member.addr)?;
    }
    Ok(())
}

#[derive(Debug, PartialEq)]
enum Source<'a> {
    Fixed(SocketAddr, u32),
    Cluster {
        node: NodeId,
        servers: HashMap<NodeId, SocketAddr>,
        managers: &'a str,
        table: ChainTableId,
    },
}

#[derive(Debug)]
struct Serve<'a> {
    dir: &'a str,
    source: Source<'a>,
    stripe: Option<u32>,
    chunk: u32,
    removal_delay: Option<Duration>,
    memory: Option<u64>,
}

fn cluster<'a>(node: &str, servers: &str, managers: &'a str, table: &str) -> Result<Source<'a>> {
    let node = NodeId(number(node, "ID")?);
    let list: Vec<_> = servers.split(',').map(server).collect::<Result<_>>()?;
    let count = list.len();
    let servers: HashMap<_, _> = list.into_iter().collect();
    if servers.len() != count || !servers.contains_key(&node) {
        return Err(invalid("SERVERS must list ID, and every server only once"));
    }
    if managers.split(',').any(str::is_empty) {
        return Err(invalid(USAGE));
    }
    Ok(Source::Cluster {
        node,
        servers,
        managers,
        table: ChainTableId(number(table, "TABLE")?),
    })
}

fn parse(mut args: &[String]) -> Result<Serve<'_>> {
    let (mut removal_delay, mut memory) = (None, None);
    while let [rest @ .., flag, value] = args {
        match flag.as_str() {
            "--removal-delay" if removal_delay.is_none() => {
                let seconds: u32 = number(value, "SECONDS")?;
                removal_delay = Some(Duration::from_secs(seconds.into()));
            }
            "--memory" if memory.is_none() => {
                memory = Some(u64::from(number::<u32>(value, "MIB")?) << 20);
            }
            _ => break,
        }
        args = rest;
    }
    let (dir, source, rest) = match args {
        [op, dir, addr, chains, rest @ ..] if op == "serve" => {
            let source = Source::Fixed(number(addr, "ADDR")?, number(chains, "CHAINS")?);
            (dir, source, rest)
        }
        [op, node, dir, servers, managers, table, rest @ ..] if op == "run" => {
            (dir, cluster(node, servers, managers, table)?, rest)
        }
        _ => return Err(invalid(USAGE)),
    };
    let unusable = match source {
        Source::Fixed(_, chains) => chains == 0 || removal_delay.is_some(),
        Source::Cluster { .. } => false,
    };
    if dir.is_empty() || unusable || rest.len() > 2 {
        return Err(invalid(USAGE));
    }
    let stripe = rest.first().map(|value| number(value, "STRIPE"));
    let chunk = rest.get(1).map(|value| number(value, "CHUNK"));
    let serve = Serve {
        dir,
        source,
        stripe: stripe.transpose()?,
        chunk: chunk.transpose()?.unwrap_or(DEFAULT_CHUNK),
        removal_delay,
        memory,
    };
    serve.layout(TABLE, 1)?;
    Ok(serve)
}

impl Serve<'_> {
    fn log(&self) -> LogOptions {
        let mut log = LogOptions::default();
        log.memory_bytes = self.memory.unwrap_or(log.memory_bytes);
        log
    }

    fn layout(&self, table: ChainTableId, chains: u32) -> Result<Layout> {
        let stripe = self.stripe.unwrap_or(chains.min(16));
        let layout = Layout::template(table, self.chunk, stripe);
        layout.validate()?;
        Ok(layout)
    }
}

/// The state of the local copy, if there is a usable one at the moment.
type Watch = Box<dyn Fn() -> Option<KvStatus> + Send + Sync>;

async fn start(serve: Serve<'_>) -> Result<(MetaServer, Watch)> {
    let mut options = StoreOptions::default();
    options.removal_delay = serve.removal_delay.unwrap_or(options.removal_delay);
    match &serve.source {
        Source::Fixed(addr, chains) => {
            let layout = serve.layout(TABLE, *chains)?;
            let chains = FixedChains {
                table: TABLE,
                version: ChainTableVersion(1),
                chains: *chains,
            };
            let kv = PartitionedKv::open(Path::new(serve.dir), PARTITIONS, serve.log())?;
            let watched = kv.clone();
            let store = MetaStore::open(kv, NoStorage, chains, SystemClock, layout, options);
            let security = server_security(*addr)?;
            let server = MetaServer::start_secure(*addr, &security, store.await?, MAINTENANCE);
            Ok((server.await?, Box::new(move || Some(watched.status()))))
        }
        Source::Cluster {
            node,
            servers,
            managers,
            table,
        } => {
            let security = server_security(servers[node])?;
            security.expect(Role::Meta, *node)?;
            let client = connect(managers).await?;
            let chains = RoutedChains::follow(Arc::clone(&client)).await?;
            let Some((_, count @ 1..)) = chains.table(*table) else {
                return Err(ThreeFsError::new(
                    StatusCode::NotFound,
                    format!("the cluster has no chains in table {}", table.0),
                ));
            };
            let layout = serve.layout(*table, count)?;
            let config = ClusterConfig {
                retry_for: STORAGE_BUDGET,
                storage: ClientConfig {
                    security: security.clone(),
                    ..ClientConfig::default()
                },
                // Looking up a length does not count as use of the file.
                background: true,
            };
            let cluster = Cluster::with(Arc::clone(&client), config).await?;
            let store = Arc::clone(cluster.store());
            let files = StoredFiles::new(store, cluster.tables().clone(), STORAGE_CALLS);
            let mut nodes: Vec<_> = servers.keys().copied().collect();
            nodes.sort_unstable();
            // Refuses the directory of a server that belongs elsewhere.
            let mut replica = ReplicaOptions::new(*node, nodes, client.cluster());
            replica.log = serve.log();
            let view = ManagedView {
                client,
                servers: servers.clone(),
            };
            view.view().await?;
            let peers = TcpPeers::new(*node, servers.clone()).with_security(security.clone());
            let replica = Replica::start(Path::new(serve.dir), view, peers, replica).await?;
            let copies = [replica.leading(), replica.following()];
            let watch = move || {
                let mut copies = copies.iter();
                copies.find_map(|copy| copy.borrow().as_ref().map(PartitionedKv::status))
            };
            let open = move |kv| {
                let (chains, layout) = (chains.clone(), layout.clone());
                let (files, options) = (files.clone(), options.clone());
                MetaStore::open(kv, files, chains, SystemClock, layout, options)
            };
            let addr = servers[node];
            let server = MetaServer::start_replica(addr, &security, replica, open, MAINTENANCE);
            Ok((server.await?, Box::new(watch)))
        }
    }
}

pub fn run(args: &[String], out: &mut impl Write) -> Result<()> {
    if matches!(args, [flag] if matches!(flag.as_str(), "help" | "-h" | "--help")) {
        writeln!(out, "{USAGE}")?;
        return Ok(());
    }
    let runtime = || Builder::new_multi_thread().enable_all().build();
    match args {
        [op, managers, first] if op == "format" => {
            server(first)?;
            return runtime()?.block_on(format(managers, first, out));
        }
        [op, dir] if op == "inspect" => {
            let end = log_end(Path::new(dir), None)?;
            writeln!(out, "epoch={} position={}", end.epoch, end.position)?;
            return Ok(());
        }
        [op, managers, first, dir, rest @ ..] if op == "recover" => {
            let accept_loss = match rest {
                [] => false,
                [flag] if flag == "--accept-loss" => true,
                _ => return Err(invalid(USAGE)),
            };
            server(first)?;
            let work = recover(managers, first, Path::new(dir), accept_loss, out);
            return runtime()?.block_on(work);
        }
        [op, managers] if op == "show" => return runtime()?.block_on(show(managers, out)),
        _ => {}
    }
    let serve = parse(args)?;
    runtime()?.block_on(async {
        let (server, copy) = start(serve).await?;
        let server = Arc::new(server);
        let watched = Arc::clone(&server);
        let _metrics = metrics::serve(&crate::auth::security()?, move |out| {
            metrics::metadata(out, &watched.status(), copy());
        })
        .await?;
        writeln!(out, "serving metadata on {}", server.local_addr())?;
        out.flush()?;
        // Committed changes are durable, so a signal can end this at any time.
        let mut known = None;
        loop {
            tokio::select! {
                () = tokio::time::sleep(MAINTENANCE) => {}
                error = server.failed() => return Err(error),
            }
            let error = match server.take_report() {
                Some(Ok(done)) => done.error,
                Some(Err(error)) => Some(error),
                None => continue,
            };
            if error != known {
                match &error {
                    Some(error) => eprintln!("background work is incomplete: {error}"),
                    None => eprintln!("background work has caught up"),
                }
                known = error;
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use threefs_core::{ChainId, ClientId, Gid, TargetId, Uid};
    use threefs_meta::ReplicaNetwork;
    use threefs_mgmtd::consensus::{FileDisk, Identity, Member};
    use threefs_mgmtd::{
        Command, ManagerServer, ReplicaConfig, ServerOptions, SteadyClock, initial_snapshot,
    };
    use threefs_proto::services::{
        Caller, MakeDirectory, PathAt, RegisterNode, RegisterTarget, RpcRequest, StatPath,
    };

    use super::*;

    fn args(line: &str) -> Vec<String> {
        line.split_whitespace().map(str::to_owned).collect()
    }

    #[test]
    fn arguments_are_checked_before_anything_starts() {
        for line in [
            "",
            "serve",
            "serve dir",
            "serve dir 127.0.0.1:0 0",
            "serve dir nowhere 4",
            "serve dir 127.0.0.1:0 4 0",
            "serve dir 127.0.0.1:0 4 1 99999999",
            "serve dir 127.0.0.1:0 4 1 4096 more",
            "run 1 dir 1=127.0.0.1:1 127.0.0.1:9",
            "run 1 dir 1=127.0.0.1:1 127.0.0.1:9 table",
            "run 1 dir 1=127.0.0.1:1 127.0.0.1:9, 1",
            "run 1 dir 1=127.0.0.1:1 127.0.0.1:9 1 0",
            "run 1 dir 1=127.0.0.1:1 127.0.0.1:9 1 1 4096 more",
            "run 2 dir 1=127.0.0.1:1 127.0.0.1:9 1",
            "run 0 dir 0=127.0.0.1:1 127.0.0.1:9 1",
            "run 1 dir 1=127.0.0.1:1,1=127.0.0.1:2 127.0.0.1:9 1",
            "run 1 dir 127.0.0.1:1 127.0.0.1:9 1",
            "format 127.0.0.1:9",
            "format 127.0.0.1:9 127.0.0.1:1",
            "show",
            "recover 127.0.0.1:9 1=127.0.0.1:1",
            "recover 127.0.0.1:9 127.0.0.1:1 dir",
            "recover 127.0.0.1:9 1=127.0.0.1:1 dir --accept",
            "run 1 dir 1=127.0.0.1:1 127.0.0.1:9 1 --removal-delay",
            "run 1 dir 1=127.0.0.1:1 127.0.0.1:9 1 --removal-delay soon",
            "serve dir 127.0.0.1:0 4 --removal-delay 1",
            "serve dir 127.0.0.1:0 4 --memory",
            "serve dir 127.0.0.1:0 4 --memory much",
            "serve dir 127.0.0.1:0 4 --memory 1 --memory 2",
        ] {
            let error = run(&args(line), &mut Vec::new()).unwrap_err();
            assert_eq!(error.code(), StatusCode::InvalidArgument, "{line}");
        }
        let line = args("serve dir 127.0.0.1:0 40");
        let layout = parse(&line).unwrap().layout(TABLE, 40).unwrap();
        assert_eq!((layout.stripe_size, layout.chunk_size), (16, DEFAULT_CHUNK));
        let line = args(
            "run 2 dir 1=127.0.0.1:1,2=127.0.0.1:2 a:1,b:2 7 3 4096 --removal-delay 5 --memory 64",
        );
        let serve = parse(&line).unwrap();
        let address = |port| SocketAddr::from(([127, 0, 0, 1], port));
        let expected = Source::Cluster {
            node: NodeId(2),
            servers: [(NodeId(1), address(1)), (NodeId(2), address(2))].into(),
            managers: "a:1,b:2",
            table: ChainTableId(7),
        };
        assert_eq!(serve.source, expected);
        assert_eq!((serve.stripe, serve.chunk), (Some(3), 4096));
        assert_eq!(serve.removal_delay, Some(Duration::from_secs(5)));
        assert_eq!(serve.log().memory_bytes, 64 << 20);
        let mut out = Vec::new();
        run(&args("--help"), &mut out).unwrap();
        assert!(out.starts_with(b"Usage"));
    }

    #[tokio::test]
    async fn the_server_starts_on_an_empty_directory() {
        let dir = std::env::temp_dir().join(format!("3fsrs-cli-meta-{}", std::process::id()));
        let line = args(&format!("serve {} 127.0.0.1:0 4", dir.display()));
        let (server, copy) = start(parse(&line).unwrap()).await.unwrap();
        assert!(copy().is_some());
        drop(copy);
        assert_ne!(server.local_addr().port(), 0);
        drop(server);
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// A single manager on a free port, with its address.
    async fn manager(dir: &Path) -> (ManagerServer, String) {
        let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = free.local_addr().unwrap();
        drop(free);
        let (cluster, node) = (7, NodeId(1));
        let member = Member {
            addr: addr.to_string(),
            voter: true,
        };
        let state = initial_snapshot([(node, member)].into()).unwrap();
        FileDisk::format(dir, Identity { cluster, node }, state).unwrap();
        let clock = SteadyClock::default();
        let replica = threefs_mgmtd::Replica::open(dir, ReplicaConfig::default(), clock).unwrap();
        let server = ManagerServer::start(replica, addr, ServerOptions::default())
            .await
            .unwrap();
        (server, addr.to_string())
    }

    fn request_of(number: u32) -> MakeDirectory {
        let caller = Caller {
            uid: Uid(0),
            gid: Gid(0),
            groups: vec![],
            client: ClientId(1),
            request: number.into(),
        };
        MakeDirectory {
            caller,
            path: PathAt::root(format!("/{number}")),
            mode: 0o755,
            recursive: false,
            layout: None,
            blobs: false,
        }
    }

    /// Create a directory on whichever server is primary, and return that.
    async fn mkdir(peers: &TcpPeers, servers: u32, number: u32) -> u32 {
        let request = request_of(number);
        let deadline = tokio::time::Instant::now() + BUDGET;
        while tokio::time::Instant::now() < deadline {
            for node in 1..=servers {
                let packet = request.encode_request(1).unwrap();
                let call = peers.call(NodeId(node), packet);
                if let Ok(Ok(reply)) = tokio::time::timeout(BUDGET / 6, call).await
                    && MakeDirectory::decode_response(1, &reply).is_ok()
                {
                    return node;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("no server made directory {number}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn servers_replace_a_lost_primary_and_follow_the_chain_table() {
        let dir = std::env::temp_dir().join(format!("3fsrs-cli-routed-{}", std::process::id()));
        let (server, addr) = manager(&dir.join("manager")).await;
        let client = connect(&addr).await.unwrap();
        // Hold all ports at once, so that they differ.
        let held: Vec<_> = (0..3)
            .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let ports: Vec<_> = held.iter().map(|l| l.local_addr().unwrap()).collect();
        drop(held);
        let servers: Vec<_> = (1..=3)
            .map(|id| format!("{id}={}", ports[id - 1]))
            .collect();
        let list = servers.join(",");
        let lines: Vec<_> = (1..=3)
            .map(|id| {
                let dir = dir.join(id.to_string());
                args(&format!("run {id} {} {list} {addr} 3", dir.display()))
            })
            .collect();
        let launch = async |id: u32| {
            let server = start(parse(&lines[id as usize - 1]).unwrap()).await;
            server.map(|(server, _)| server)
        };

        let table = ChainTableId(3);
        let join = RegisterNode {
            cluster: client.cluster(),
            node: NodeId(1),
            addr: "127.0.0.1:1".to_owned(),
            peer_addr: None,
            targets: [1, 2]
                .map(|id| RegisterTarget {
                    target: TargetId(id),
                    disk: id.to_string(),
                    adopted: None,
                    complete: false,
                })
                .to_vec(),
        };
        client.call(&join, BUDGET).await.unwrap();
        // Neither the table nor the record of the primary exists yet.
        let error = launch(1).await.err().unwrap();
        assert_eq!(error.code(), StatusCode::NotFound);
        let grow = async |client: &ManagerClient, chains: u32| {
            let chain = Command::SetChain {
                id: ChainId(chains),
                targets: vec![TargetId(chains.into())],
            };
            client.apply(&chain, BUDGET).await.unwrap();
            let chains = (1..=chains).map(ChainId).collect();
            let change = Command::SetTable { id: table, chains };
            client.apply(&change, BUDGET).await.unwrap();
        };
        grow(&client, 1).await;
        let error = launch(1).await.err().unwrap();
        assert_eq!(error.code(), StatusCode::NotFound);
        let mut out = Vec::new();
        assert!(show(&addr, &mut out).await.is_err());
        format(&addr, &servers[0], &mut out).await.unwrap();
        let error = format(&addr, &servers[1], &mut out).await.unwrap_err();
        assert_eq!(error.code(), StatusCode::AlreadyExists);

        let chains = RoutedChains::follow(Arc::clone(&client)).await.unwrap();
        assert_eq!(chains.table(table), Some((ChainTableVersion(1), 1)));
        let mut running = HashMap::new();
        for id in 1..=3 {
            running.insert(id, launch(id).await.unwrap());
        }
        let addresses = (1..=3).map(NodeId).zip(ports.iter().copied()).collect();
        let peers = TcpPeers::new(NodeId(9), addresses);
        assert_eq!(mkdir(&peers, 3, 1).await, 1);
        let complete = async || {
            let wait = async {
                loop {
                    let view = client.group(GROUP, BUDGET).await.unwrap().unwrap();
                    if view.members.len() == 3 {
                        return view;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            };
            tokio::time::timeout(BUDGET, wait).await.unwrap()
        };
        complete().await;
        let export = client.export(BUDGET).await.unwrap();
        drop(running.remove(&1));
        let second = mkdir(&peers, 3, 2).await;
        assert_ne!(second, 1);
        // The old one comes back as a backup, on the same address.
        let deadline = tokio::time::Instant::now() + BUDGET;
        while tokio::time::Instant::now() < deadline {
            if let Ok(server) = launch(1).await {
                running.insert(1, server);
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let view = complete().await;
        assert_ne!(view.primary, NodeId(1));
        assert!(view.members.iter().all(|m| {
            let addr = ports[m.node.0 as usize - 1];
            m.addr == addr.to_string()
        }));
        let mut out = Vec::new();
        show(&addr, &mut out).await.unwrap();
        let out = String::from_utf8(out).unwrap();
        assert_eq!(out.matches("backup").count(), 2, "{out}");

        grow(&client, 2).await;
        let changed = async {
            while chains.table(table) != Some((ChainTableVersion(2), 2)) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::time::timeout(BUDGET, changed).await.unwrap();
        // Without a manager, the last known table stays in use.
        drop(server);
        tokio::time::sleep(REFRESH + REFRESH / 2).await;
        assert_eq!(chains.table(table), Some((ChainTableVersion(2), 2)));
        drop(running);

        // New managers get an export from before the last primary and table.
        let (_server, addr) = manager(&dir.join("new manager")).await;
        let client = connect(&addr).await.unwrap();
        client.import(export, BUDGET).await.unwrap();
        client.call(&join, BUDGET).await.unwrap();
        grow(&client, 2).await;
        assert_eq!(
            client.group(GROUP, BUDGET).await.unwrap().unwrap().primary,
            NodeId(1)
        );
        let first = dir.join("1");
        let mut out = Vec::new();
        let released = async {
            while log_end(&first, None).is_err() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::time::timeout(BUDGET, released).await.unwrap();
        let backup = dir.join("backup");
        let copy = |from: &Path, to: &Path| {
            std::fs::create_dir_all(to).unwrap();
            for entry in std::fs::read_dir(from).unwrap() {
                let entry = entry.unwrap();
                std::fs::copy(entry.path(), to.join(entry.file_name())).unwrap();
            }
        };
        copy(&first, &backup);
        recover(&addr, &servers[0], &first, false, &mut out)
            .await
            .unwrap();
        let error = recover(&addr, &servers[0], &first, false, &mut out).await;
        assert_eq!(error.unwrap_err().code(), StatusCode::AlreadyExists);
        let launch_all = async || {
            let mut running = Vec::new();
            for id in 1..=3 {
                let dir = dir.join(id.to_string());
                let line = args(&format!("run {id} {} {list} {addr} 3", dir.display()));
                running.push(start(parse(&line).unwrap()).await.unwrap().0);
            }
            running
        };
        let running = launch_all().await;
        mkdir(&peers, 3, 1000).await;
        // The first directory is from before.
        let mut caller = request_of(1).caller;
        caller.request = 0;
        let exists = async |name: u64| {
            let stat = StatPath {
                caller: caller.clone(),
                path: PathAt::root(format!("/{name}")),
                follow: true,
            };
            let found = async {
                loop {
                    for node in 1..=3 {
                        let packet = stat.encode_request(1).unwrap();
                        let reply = peers.call(NodeId(node), packet).await;
                        match reply.and_then(|reply| StatPath::decode_response(1, &reply)) {
                            Ok(_) => return true,
                            Err(error) if error.code() == StatusCode::NotFound => return false,
                            Err(_) => {}
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            };
            tokio::time::timeout(BUDGET, found).await.unwrap()
        };
        assert!(exists(1).await && exists(1000).await);
        drop(running);

        // All servers go back to an older copy, but only on request.
        let second = dir.join("2");
        let released = async {
            while (1..=3).any(|id| log_end(&dir.join(id.to_string()), None).is_err()) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::time::timeout(BUDGET, released).await.unwrap();
        std::fs::remove_dir_all(&second).unwrap();
        copy(&backup, &second);
        let error = recover(&addr, &servers[1], &second, false, &mut out).await;
        assert_eq!(error.unwrap_err().code(), StatusCode::AlreadyExists);
        recover(&addr, &servers[1], &second, true, &mut out)
            .await
            .unwrap();
        let running = launch_all().await;
        assert!(exists(1).await && !exists(1000).await);
        drop(running);
        tokio::time::sleep(Duration::from_millis(100)).await;
        std::fs::remove_dir_all(dir).unwrap();
    }
}
