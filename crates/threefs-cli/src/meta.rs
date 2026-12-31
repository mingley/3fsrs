//! Metadata server command.

use std::collections::BTreeMap;
use std::io::Write;
use std::net::SocketAddr;
use std::path::Path;
use std::str::FromStr;
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

use threefs_core::{
    ChainTableId, ChainTableVersion, NodeId, Result, RoutingInfoVersion, StatusCode, ThreeFsError,
};
use threefs_meta::{
    ChainTables, FixedChains, LogOptions, MetaServer, MetaStore, NoStorage, PartitionedKv,
    StoreOptions, SystemClock,
};
use threefs_mgmtd::{ManagerClient, RoutingInfo};
use threefs_proto::services::{DEFAULT_CHUNK, Layout};
use tokio::runtime::Builder;

const USAGE: &str = "\
Usage: threefs meta run DIR ADDR MANAGERS TABLE [STRIPE [CHUNK]]
       threefs meta serve DIR ADDR CHAINS [STRIPE [CHUNK]]

Serve file system metadata from DIR on ADDR, such as 127.0.0.1:7000. New files
use up to STRIPE chains of a chain table, and chunks of CHUNK bytes. An existing
DIR keeps its default table, stripe and chunk size. One process serves a DIR,
and holds all of its metadata in memory.

Run follows the chain tables of a cluster. MANAGERS is a comma-separated list of
manager addresses. TABLE must exist before the first start. Serve is for local
development and assumes a table 1 of CHAINS chains that never changes.

The service trusts the user in each request and has no encryption. Only expose
ADDR to trusted clients.

These commands do not connect to chunk storage yet. Names, attributes and
recorded lengths work. The data of removed files stays in storage, and a request
that needs a stored length fails with Unavailable.";

const TABLE: ChainTableId = ChainTableId(1);
const PARTITIONS: usize = 256;
const MAINTENANCE: Duration = Duration::from_secs(10);
const REFRESH: Duration = Duration::from_secs(2);
const BUDGET: Duration = Duration::from_secs(30);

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
    async fn follow(managers: &str) -> Result<Self> {
        let managers = managers.split(',').map(str::to_owned).collect();
        let client = ManagerClient::discover(NodeId(0), managers, BUDGET).await?;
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

#[derive(Debug, PartialEq)]
enum Source<'a> {
    Fixed(u32),
    Managers(&'a str, ChainTableId),
}

struct Serve<'a> {
    dir: &'a str,
    addr: SocketAddr,
    source: Source<'a>,
    stripe: Option<u32>,
    chunk: u32,
}

fn parse(args: &[String]) -> Result<Serve<'_>> {
    let (dir, addr, source, rest) = match args {
        [op, dir, addr, chains, rest @ ..] if op == "serve" => {
            (dir, addr, Source::Fixed(number(chains, "CHAINS")?), rest)
        }
        [op, dir, addr, managers, table, rest @ ..] if op == "run" => {
            let table = ChainTableId(number(table, "TABLE")?);
            (dir, addr, Source::Managers(managers, table), rest)
        }
        _ => return Err(invalid(USAGE)),
    };
    let unusable = match source {
        Source::Fixed(chains) => chains == 0,
        Source::Managers(managers, _) => managers.split(',').any(str::is_empty),
    };
    if dir.is_empty() || unusable || rest.len() > 2 {
        return Err(invalid(USAGE));
    }
    let stripe = rest.first().map(|value| number(value, "STRIPE"));
    let chunk = rest.get(1).map(|value| number(value, "CHUNK"));
    let serve = Serve {
        dir,
        addr: number(addr, "ADDR")?,
        source,
        stripe: stripe.transpose()?,
        chunk: chunk.transpose()?.unwrap_or(DEFAULT_CHUNK),
    };
    serve.layout(TABLE, 1)?;
    Ok(serve)
}

impl Serve<'_> {
    fn layout(&self, table: ChainTableId, chains: u32) -> Result<Layout> {
        let stripe = self.stripe.unwrap_or(chains.min(16));
        let layout = Layout::template(table, self.chunk, stripe);
        layout.validate()?;
        Ok(layout)
    }
}

async fn start(serve: Serve<'_>) -> Result<MetaServer> {
    match serve.source {
        Source::Fixed(chains) => {
            let layout = serve.layout(TABLE, chains)?;
            let chains = FixedChains {
                table: TABLE,
                version: ChainTableVersion(1),
                chains,
            };
            open(&serve, chains, layout).await
        }
        Source::Managers(managers, table) => {
            let chains = RoutedChains::follow(managers).await?;
            let Some((_, count @ 1..)) = chains.table(table) else {
                return Err(ThreeFsError::new(
                    StatusCode::NotFound,
                    format!("the cluster has no chains in table {}", table.0),
                ));
            };
            let layout = serve.layout(table, count)?;
            open(&serve, chains, layout).await
        }
    }
}

async fn open(serve: &Serve<'_>, chains: impl ChainTables, layout: Layout) -> Result<MetaServer> {
    let kv = PartitionedKv::open(Path::new(serve.dir), PARTITIONS, LogOptions::default())?;
    let options = StoreOptions::default();
    let store = MetaStore::open(kv, NoStorage, chains, SystemClock, layout, options).await?;
    MetaServer::start(serve.addr, store, MAINTENANCE).await
}

pub fn run(args: &[String], out: &mut impl Write) -> Result<()> {
    if matches!(args, [flag] if matches!(flag.as_str(), "help" | "-h" | "--help")) {
        writeln!(out, "{USAGE}")?;
        return Ok(());
    }
    let serve = parse(args)?;
    let runtime = Builder::new_multi_thread().enable_all().build()?;
    runtime.block_on(async {
        let server = start(serve).await?;
        writeln!(out, "serving metadata on {}", server.local_addr())?;
        out.flush()?;
        // Committed changes are durable, so a signal can end this at any time.
        let mut known = None;
        loop {
            tokio::time::sleep(MAINTENANCE).await;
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
    use threefs_core::{ChainId, TargetId};
    use threefs_mgmtd::consensus::{FileDisk, Identity, Member};
    use threefs_mgmtd::{
        Command, ManagerServer, Replica, ReplicaConfig, ServerOptions, SteadyClock,
        initial_snapshot,
    };
    use threefs_proto::services::{RegisterNode, RegisterTarget};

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
            "run dir 127.0.0.1:0 127.0.0.1:1",
            "run dir 127.0.0.1:0 127.0.0.1:1 table",
            "run dir 127.0.0.1:0 127.0.0.1:1, 1",
            "run dir 127.0.0.1:0 127.0.0.1:1 1 0",
            "run dir 127.0.0.1:0 127.0.0.1:1 1 1 4096 more",
        ] {
            let error = run(&args(line), &mut Vec::new()).unwrap_err();
            assert_eq!(error.code(), StatusCode::InvalidArgument, "{line}");
        }
        let line = args("serve dir 127.0.0.1:0 40");
        let layout = parse(&line).unwrap().layout(TABLE, 40).unwrap();
        assert_eq!((layout.stripe_size, layout.chunk_size), (16, DEFAULT_CHUNK));
        let line = args("run dir 127.0.0.1:0 a:1,b:2 7 3 4096");
        let serve = parse(&line).unwrap();
        assert_eq!(serve.source, Source::Managers("a:1,b:2", ChainTableId(7)));
        assert_eq!((serve.stripe, serve.chunk), (Some(3), 4096));
        let mut out = Vec::new();
        run(&args("--help"), &mut out).unwrap();
        assert!(out.starts_with(b"Usage"));
    }

    #[tokio::test]
    async fn the_server_starts_on_an_empty_directory() {
        let dir = std::env::temp_dir().join(format!("3fsrs-cli-meta-{}", std::process::id()));
        let line = args(&format!("serve {} 127.0.0.1:0 4", dir.display()));
        let server = start(parse(&line).unwrap()).await.unwrap();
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
        let replica = Replica::open(dir, ReplicaConfig::default(), clock).unwrap();
        let server = ManagerServer::start(replica, addr, ServerOptions::default())
            .await
            .unwrap();
        (server, addr.to_string())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn new_files_follow_the_chain_table_of_the_cluster() {
        let dir = std::env::temp_dir().join(format!("3fsrs-cli-routed-{}", std::process::id()));
        let (server, addr) = manager(&dir.join("manager")).await;
        let client = ManagerClient::discover(NodeId(0), vec![addr.clone()], BUDGET);
        let client = client.await.unwrap();
        let line = args(&format!("run {} 127.0.0.1:0 {addr} 3", dir.display()));
        let serve = || parse(&line).unwrap();
        let error = start(serve()).await.err().unwrap();
        assert_eq!(error.code(), StatusCode::NotFound);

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
                })
                .to_vec(),
        };
        client.call(&join, BUDGET).await.unwrap();
        let grow = async |chains: u32| {
            let chain = Command::SetChain {
                id: ChainId(chains),
                targets: vec![TargetId(chains.into())],
            };
            client.apply(&chain, BUDGET).await.unwrap();
            let chains = (1..=chains).map(ChainId).collect();
            let change = Command::SetTable { id: table, chains };
            client.apply(&change, BUDGET).await.unwrap();
        };
        grow(1).await;
        let chains = RoutedChains::follow(&addr).await.unwrap();
        assert_eq!(chains.table(table), Some((ChainTableVersion(1), 1)));
        let metadata = start(serve()).await.unwrap();

        grow(2).await;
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
        drop(metadata);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
