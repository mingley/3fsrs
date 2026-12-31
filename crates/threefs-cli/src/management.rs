//! Replicated managers, and a single authority for local development. The
//! endpoint of the latter exposes routing reads only, and its mutations
//! require exclusive access to the store.

use std::collections::BTreeMap;
use std::fs;
use std::io::{self, Read, Write};
use std::net::SocketAddr;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use threefs_core::{NodeId, Result, RoutingInfoVersion, StatusCode, ThreeFsError};
use threefs_mgmtd::consensus::{FileDisk, Identity, Member};
use threefs_mgmtd::{
    Authority, Command, FileStore, Lease, ManagerClient, ManagerServer, Replica, ReplicaConfig,
    RoutingInfo, RoutingService, SteadyClock, decode_snapshot, initial_snapshot,
};
use threefs_net::{TcpServer, TcpTransport, Transport};
use threefs_proto::services::{GetRoutingInfo, Manager, Managers, RpcRequest};
use tokio::runtime::{Builder, Runtime};

const PRIMARY: NodeId = NodeId(1);
const LEASE_MICROS: u64 = 10_000_000;
const MAX_COMMAND_BYTES: u64 = 64 * 1024;
const BUDGET: Duration = Duration::from_secs(30);
const USAGE: &str = "\
Usage: threefs mgmtd format DIR CLUSTER ID [ID=ADDR ...]
       threefs mgmtd run DIR LISTEN
       threefs mgmtd managers MANAGERS
       threefs mgmtd add MANAGERS ID=ADDR
       threefs mgmtd promote MANAGERS ID=ADDR
       threefs mgmtd remove MANAGERS ID
       threefs mgmtd show MANAGERS
       threefs mgmtd send MANAGERS < command.json

Run three or five managers that elect a leader and survive the loss of a
minority. Format one directory per manager with the same cluster number and
the same list of all founding managers. ADDR is host:port as the others reach
it. MANAGERS is a comma-separated list of any of these addresses.

To replace a manager, format a directory for a new ID without a list, run it,
then add it, promote it and remove the old one. Never format a directory again
for an ID that was in use. The network must be trusted, as there is no
authentication or encryption.

Show prints the current routing table as JSON. Send applies one JSON command,
for example {\"SetChain\":{\"id\":1,\"targets\":[1,2,3]}}.

Single process, for local development only:

       threefs mgmtd serve DIR ADDR
       threefs mgmtd routing ADDR
       threefs mgmtd apply DIR < command.json

Serve routing reads on a numeric loopback address (127.0.0.1:0 selects a port).
Routing prints the current snapshot as JSON. Stop the server before applying
one JSON command of at most 64 KiB, for example {\"Register\":7}.";

fn invalid(message: &str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, message)
}

fn loopback(value: &str) -> Result<SocketAddr> {
    value
        .parse::<SocketAddr>()
        .ok()
        .filter(|addr| addr.ip().is_loopback())
        .ok_or_else(|| invalid("ADDR must be a numeric loopback address with a port"))
}

fn acquire(dir: &str) -> Result<(Authority, Lease)> {
    let root = Path::new(dir);
    if dir.is_empty() || root.is_symlink() {
        return Err(invalid("expected a local management directory"));
    }
    // Recovery may delete the temporary snapshot. Require the stable lock
    // file to identify a store, including an interrupted initialization.
    if root.try_exists()? {
        let mut empty = true;
        let mut lock = false;
        for entry in fs::read_dir(root)? {
            let entry = entry?;
            empty = false;
            let meta = entry.path().symlink_metadata()?;
            if !meta.is_file() || meta.nlink() != 1 {
                return Err(invalid("expected regular, unshared management files"));
            }
            match entry.file_name().to_str() {
                Some("mgmtd.lock") if meta.len() <= 1 => lock = true,
                Some("mgmtd.snapshot" | ".mgmtd.pending") => {}
                _ => return Err(invalid("unrelated file in management directory")),
            }
        }
        if !empty && !lock {
            return Err(invalid("unrecognized management directory"));
        }
    }
    let authority = Authority::new(FileStore::open(root)?, SteadyClock::default())?;
    let lease = authority.acquire(PRIMARY, LEASE_MICROS)?;
    Ok((authority, lease))
}

async fn serve(dir: &str, addr: SocketAddr, stdout: &mut impl Write) -> Result<()> {
    let (authority, mut lease) = acquire(dir)?;
    let authority = Arc::new(authority);
    let service = RoutingService::new(Arc::clone(&authority));
    let server = TcpServer::bind(addr, move |request| {
        std::future::ready(service.handle(request))
    })
    .await?;
    writeln!(stdout, "listening {}", server.local_addr())?;
    stdout.flush()?;
    loop {
        tokio::time::sleep(Duration::from_secs(3)).await;
        lease = authority.renew(lease, LEASE_MICROS)?;
    }
}

async fn routing(addr: SocketAddr, stdout: &mut impl Write) -> Result<()> {
    if addr.port() == 0 {
        return Err(invalid("routing requires a nonzero port"));
    }
    let client = TcpTransport::connect(NodeId(0), PRIMARY, addr).await?;
    let request = GetRoutingInfo {
        known_version: RoutingInfoVersion(0),
    }
    .encode_request(1)?;
    let reply = client.call(PRIMARY, request).await?;
    let response = GetRoutingInfo::decode_response(1, &reply)?;
    let snapshot = decode_snapshot(&response.snapshot)?;
    if snapshot.version != response.version {
        return Err(ThreeFsError::new(
            StatusCode::VersionMismatch,
            "inconsistent routing reply",
        ));
    }
    print_routing(&snapshot, stdout)
}

fn print_routing(routing: &RoutingInfo, stdout: &mut impl Write) -> Result<()> {
    serde_json::to_writer(&mut *stdout, routing)
        .map_err(|err| ThreeFsError::new(StatusCode::Internal, err.to_string()))?;
    writeln!(stdout)?;
    Ok(())
}

fn client_runtime() -> Result<Runtime> {
    Ok(Builder::new_current_thread().enable_all().build()?)
}

fn read_command() -> Result<Command> {
    let mut input = Vec::new();
    io::stdin()
        .lock()
        .take(MAX_COMMAND_BYTES + 1)
        .read_to_end(&mut input)?;
    if input.len() as u64 > MAX_COMMAND_BYTES {
        return Err(invalid("management command exceeds 64 KiB"));
    }
    serde_json::from_slice(&input)
        .map_err(|err| invalid(&format!("invalid management command: {err}")))
}

fn number<T: std::str::FromStr>(value: &str, what: &str) -> Result<T> {
    value
        .parse()
        .map_err(|_| invalid(&format!("{what} must be a number")))
}

fn node_id(value: &str) -> Result<NodeId> {
    match number(value, "manager ID")? {
        0 => Err(invalid("manager ID must not be zero")),
        id => Ok(NodeId(id)),
    }
}

/// Parse `ID=HOST:PORT`.
fn manager(value: &str) -> Result<(NodeId, String)> {
    let (id, addr) = value
        .split_once('=')
        .filter(|(_, addr)| {
            addr.rsplit_once(':')
                .is_some_and(|(host, port)| !host.is_empty() && port.parse::<u16>().is_ok())
        })
        .ok_or_else(|| invalid("expected a manager as ID=HOST:PORT"))?;
    Ok((node_id(id)?, addr.to_owned()))
}

fn format(dir: &str, cluster: &str, id: &str, founders: &[String]) -> Result<()> {
    let identity = Identity {
        cluster: number(cluster, "CLUSTER")?,
        node: node_id(id)?,
    };
    if identity.cluster == 0 {
        return Err(invalid("CLUSTER must not be zero"));
    }
    let mut members = BTreeMap::new();
    for founder in founders {
        let (id, addr) = manager(founder)?;
        if members.insert(id, Member { addr, voter: true }).is_some() {
            return Err(invalid("duplicate manager ID"));
        }
    }
    if !members.is_empty() && !members.contains_key(&identity.node) {
        return Err(invalid("the list must include this manager"));
    }
    FileDisk::format(Path::new(dir), identity, initial_snapshot(members)?)
}

async fn run_manager(dir: &str, listen: &str, stdout: &mut impl Write) -> Result<()> {
    let listen = listen
        .parse()
        .map_err(|_| invalid("LISTEN must be a numeric address with a port"))?;
    let replica = Replica::open(
        Path::new(dir),
        ReplicaConfig::default(),
        SteadyClock::default(),
    )?;
    let server = ManagerServer::start(replica, listen).await?;
    writeln!(stdout, "listening {}", server.local_addr())?;
    stdout.flush()?;
    Err(server.failed().await)
}

async fn connect(managers: &str) -> Result<ManagerClient> {
    let managers = managers.split(',').map(str::to_owned).collect();
    ManagerClient::discover(NodeId(0), managers, BUDGET).await
}

fn print_managers(managers: &Managers, stdout: &mut impl Write) -> Result<()> {
    writeln!(
        stdout,
        "cluster={} term={}",
        managers.cluster, managers.term
    )?;
    for member in &managers.members {
        let role = match member.voter {
            _ if Some(member.node) == managers.leader => "leader",
            true => "voter",
            false => "joining",
        };
        writeln!(stdout, "{}={} {role}", member.node.get(), member.addr)?;
    }
    Ok(())
}

async fn administer(op: &str, managers: &str, value: &str, stdout: &mut impl Write) -> Result<()> {
    let (node, member) = match op {
        "remove" => (node_id(value)?, None),
        _ => {
            let (node, addr) = manager(value)?;
            let voter = op == "promote";
            (node, Some(Manager { node, addr, voter }))
        }
    };
    let client = connect(managers).await?;
    let managers = client.change_manager(node, member, BUDGET).await?;
    print_managers(&managers, stdout)
}

fn apply(dir: &str, stdout: &mut impl Write) -> Result<()> {
    let command = read_command()?;
    let (authority, lease) = acquire(dir)?;
    let version = authority.apply(lease, command)?;
    writeln!(stdout, "version={}", version.get())?;
    Ok(())
}

pub(super) fn run(args: &[String], stdout: &mut impl Write) -> Result<()> {
    let [op, rest @ ..] = args else {
        return Err(ThreeFsError::unimplemented(
            "bare mgmtd (run threefs mgmtd --help)",
        ));
    };
    match (op.as_str(), rest) {
        ("help" | "-h" | "--help", []) => writeln!(stdout, "{USAGE}")?,
        ("format", [dir, cluster, id, founders @ ..]) => format(dir, cluster, id, founders)?,
        ("run", [dir, listen]) => Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()?
            .block_on(run_manager(dir, listen, stdout))?,
        ("managers", [managers]) => client_runtime()?.block_on(async {
            let managers = connect(managers).await?.managers(BUDGET).await?;
            print_managers(&managers, stdout)
        })?,
        ("add" | "promote" | "remove", [managers, value]) => {
            client_runtime()?.block_on(administer(op, managers, value, stdout))?;
        }
        ("show", [managers]) => client_runtime()?.block_on(async {
            let client = connect(managers).await?;
            let routing = client.routing(RoutingInfoVersion(0), BUDGET).await?;
            print_routing(&routing.unwrap_or_default(), stdout)
        })?,
        ("send", [managers]) => {
            let command = read_command()?;
            let version = client_runtime()?.block_on(async {
                let client = connect(managers).await?;
                client.apply(&command, BUDGET).await
            })?;
            writeln!(stdout, "version={}", version.get())?;
        }
        ("apply", [dir]) => apply(dir, stdout)?,
        ("serve", [dir, addr]) => Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()?
            .block_on(serve(dir, loopback(addr)?, stdout))?,
        ("routing", [addr]) => Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(routing(loopback(addr)?, stdout))?,
        _ => return Err(invalid(USAGE)),
    }
    stdout.flush()?;
    Ok(())
}
