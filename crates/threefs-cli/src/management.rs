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
use std::time::{Duration, Instant};

use crate::auth::{security, server_security};
use crate::metrics;
use threefs_core::{NodeId, Result, RoutingInfoVersion, StatusCode, ThreeFsError};
use threefs_mgmtd::consensus::{FileDisk, Identity, Member};
use threefs_mgmtd::{
    AdminSecret, Authority, Command, FileStore, Lease, MAX_CONFIG_BYTES, ManagerClient,
    ManagerServer, Replica, ReplicaConfig, RoutingInfo, RoutingService, ServerOptions, SteadyClock,
    decode_snapshot, initial_snapshot,
};
use threefs_net::{Role, ServerLimits, TcpServer, TcpTransport, Transport};
use threefs_proto::services::{
    GetConfig, GetRoutingInfo, Label, ListConfigs, ListSessions, Manager, Managers, RpcRequest,
    TagClients,
};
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
       threefs mgmtd check MANAGERS [SECONDS]
       threefs mgmtd export MANAGERS > state.json
       threefs mgmtd import MANAGERS < state.json
       threefs mgmtd configs MANAGERS
       threefs mgmtd config MANAGERS KIND [VERSION]
       threefs mgmtd configure MANAGERS KIND CURRENT [WHY] < content
       threefs mgmtd clients MANAGERS
       threefs mgmtd label MANAGERS UNIVERSAL-ID [KEY=VALUE | -KEY ...]

Run three or five managers that elect a leader and survive the loss of a
minority. Format one directory per manager with the same cluster number and
the same list of all founding managers. ADDR is host:port as the others reach
it. MANAGERS is a comma-separated list of any of these addresses.

To replace a manager, format a directory for a new ID without a list, run it,
then add it, promote it and remove the old one. Never format a directory again
for an ID that was in use.

Set THREEFS_ADMIN_SECRET_FILE to the path of a file with at least 16 random
bytes of text, for run and for every command that changes something. Managers
then refuse changes without this secret, and storage nodes that were not added
with {\"AddNode\":ID} before. All managers need the same secret. It protects
nothing else. Certificates do, see threefs auth --help. With them, the commands
that change something, and configs, need an admin certificate.

Show prints the current routing table as JSON. Send applies one JSON command,
for example {\"SetChain\":{\"id\":1,\"targets\":[1,2,3]}}.

Check lists what needs attention: nodes that are offline, refused disks,
chains that do not serve, and targets that no chain uses. It exits with 1 if a
node, disk or chain does not work, and with 2 if it could not find out.
Managers notice only after some seconds that a server is gone. With SECONDS,
check therefore waits up to that long until all was well for 12 seconds and no
server or manager changed. Use this after each restart.

Export writes everything that the managers know. Keep a recent one elsewhere,
at least after every change of chains or tables. If all managers are lost for
good, format new ones with the same cluster number, run them, and import it
before anything else. They then wait until the storage servers have shown their
disks, and continue with the newest data. Check shows the chains that still
wait. {\"AdoptStale\":{\"chain\":1,\"target\":2}} picks a target if the newest one
is lost. Never do this while an old manager may still run.

Configure publishes the configuration of one kind of process. Storage nodes
follow the kind \"storage\". CURRENT is the latest version, 0 at first, so that
nobody overwrites a change that they did not see. Clients lists the sessions of
running clients. Label prints and changes the labels of a universal client ID.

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
    let handler = move |_, request| std::future::ready(service.handle(request));
    let security = server_security(addr)?;
    let server = TcpServer::bind_secure(addr, ServerLimits::default(), &security, handler).await?;
    let _metrics = metrics::serve(&security, |_| {}).await?;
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
    let (security, role) = (security()?, Role::Manager);
    let client =
        TcpTransport::connect_secure(&security, NodeId(0), PRIMARY, false, role, addr, 1).await?;
    let request = GetRoutingInfo {
        cluster: 0,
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
    Command::from_json(&input)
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
    let listen: SocketAddr = listen
        .parse()
        .map_err(|_| invalid("LISTEN must be a numeric address with a port"))?;
    let replica = Replica::open(
        Path::new(dir),
        ReplicaConfig::default(),
        SteadyClock::default(),
    )?;
    let options = ServerOptions {
        secret: admin_secret()?,
        security: server_security(listen)?,
    };
    let security = options.security.clone();
    let server = Arc::new(ManagerServer::start(replica, listen, options).await?);
    let watched = Arc::clone(&server);
    let _metrics = metrics::serve(&security, move |out| {
        let replica = watched.replica();
        metrics::manager(out, &replica.status(), &replica.snapshot());
    })
    .await?;
    writeln!(stdout, "listening {}", server.local_addr())?;
    stdout.flush()?;
    Err(server.failed().await)
}

fn admin_secret() -> Result<Option<AdminSecret>> {
    std::env::var_os("THREEFS_ADMIN_SECRET_FILE")
        .map(|path| AdminSecret::read(Path::new(&path)))
        .transpose()
}

async fn connect(managers: &str) -> Result<ManagerClient> {
    let managers = managers.split(',').map(str::to_owned).collect();
    let client = ManagerClient::discover(security()?, NodeId(0), managers, BUDGET).await?;
    Ok(match admin_secret()? {
        Some(secret) => client.with_secret(secret),
        None => client,
    })
}

fn read_export() -> Result<Vec<u8>> {
    let mut input = Vec::new();
    let limit = threefs_proto::MAX_PAYLOAD_LEN as u64;
    io::stdin().lock().take(limit + 1).read_to_end(&mut input)?;
    if input.len() as u64 > limit {
        return Err(invalid("oversized export"));
    }
    Ok(input)
}

/// One line for each thing that an operator may have to act on.
/// Returns whether all nodes, disks and chains work. Spare targets and what was
/// disabled on purpose are listed, but are no problem.
fn problems(routing: &RoutingInfo, out: &mut impl Write) -> Result<bool> {
    let mut healthy = true;
    use threefs_core::PublicTargetState::{LastSrv, Offline, Serving};
    for (id, node) in &routing.nodes {
        match (node.online, node.disabled) {
            (_, true) => writeln!(out, "{id}: disabled")?,
            (false, false) => {
                healthy = false;
                writeln!(out, "{id}: offline")?;
            }
            (true, false) => {}
        }
    }
    for (id, target) in &routing.targets {
        if let Some(fault) = target.fault {
            healthy = false;
            writeln!(out, "{id} on {}: disk refused, {fault:?}", target.node)?;
        }
        if target.disabled {
            writeln!(out, "{id} on {}: disabled", target.node)?;
        }
        if target.chain.is_none() {
            writeln!(out, "{id} on {}: in no chain", target.node)?;
        }
    }
    for (id, chain) in &routing.chains {
        if let Some(recovery) = routing.recovering.get(id) {
            healthy = false;
            write!(out, "{id}: waits for its disks since an import.")?;
            for target in &chain.preferred {
                match recovery.found.get(target) {
                    None => write!(out, " {target} missing.")?,
                    Some(found) => {
                        let state = if found.complete {
                            "complete"
                        } else {
                            "incomplete"
                        };
                        write!(out, " {target} {state} at {}.", found.version)?;
                    }
                }
            }
            writeln!(out, " Newest: {}", recovery.newest)?;
            continue;
        }
        let states = || chain.targets.iter().map(|id| routing.targets[id].public);
        let serving = states().filter(|state| *state == Serving).count();
        if serving == chain.targets.len() {
            continue;
        }
        healthy = false;
        write!(out, "{id}: {serving} of {} serve.", chain.targets.len())?;
        for (target, state) in chain.targets.iter().zip(states()) {
            match state {
                Serving => {}
                LastSrv => write!(out, " Needs {target}, which was the last one.")?,
                Offline => write!(out, " {target} offline.")?,
                _ => write!(out, " {target} {state:?}.")?,
            }
        }
        writeln!(out)?;
    }
    if healthy {
        writeln!(out, "healthy: {} chains serve", routing.chains.len())?;
    }
    Ok(healthy)
}

/// A manager waits for 10 seconds before it takes a silent server offline, and a
/// new leader starts to count anew.
const SETTLED: Duration = Duration::from_secs(12);

/// The routing table, and whether it was healthy and the same for long enough.
/// Without a limit, any healthy table will do.
async fn check(managers: &str, limit: Option<u32>) -> Result<(Arc<RoutingInfo>, bool)> {
    let deadline = Instant::now() + Duration::from_secs(limit.unwrap_or(0).into());
    let client = connect(managers).await?;
    let mut since = None;
    loop {
        // Before the table, so that a later change of leader is noticed.
        let asked = Instant::now();
        let state = async {
            let term = client.managers(BUDGET).await?.term;
            let routing = client.routing(RoutingInfoVersion(0), BUDGET).await?;
            Ok::<_, ThreeFsError>((term, routing.unwrap_or_default()))
        };
        let state = state.await;
        let over = Instant::now() >= deadline;
        match state {
            Ok((_, routing)) if limit.is_none() => return Ok((routing, true)),
            Ok((term, routing)) => {
                let now = (term, routing.version);
                let start = match since {
                    Some((known, start)) if known == now => start,
                    _ => asked,
                };
                let settled = start.elapsed() >= SETTLED;
                if over || (settled && problems(&routing, &mut io::sink())?) {
                    return Ok((routing, settled));
                }
                since = Some((now, start));
            }
            Err(error) if over => return Err(error),
            Err(_) => since = None,
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

async fn configs(managers: &str, stdout: &mut impl Write) -> Result<()> {
    let client = connect(managers).await?;
    let request = ListConfigs {
        cluster: client.cluster(),
    };
    for kind in client.call(&request, BUDGET).await?.kinds {
        writeln!(stdout, "{} {:?}", kind.kind, kind.versions)?;
    }
    Ok(())
}

async fn config(
    managers: &str,
    kind: &str,
    version: Option<u64>,
    stdout: &mut impl Write,
) -> Result<()> {
    let client = connect(managers).await?;
    let request = GetConfig {
        cluster: client.cluster(),
        kind: kind.to_owned(),
        version,
        known: 0,
    };
    let config = client.call(&request, BUDGET).await?.config;
    let config = config
        .ok_or_else(|| ThreeFsError::new(StatusCode::NotFound, "no such configuration version"))?;
    stdout.write_all(config.content.as_bytes())?;
    Ok(())
}

async fn configure(
    managers: &str,
    kind: &str,
    current: u64,
    why: &str,
    stdout: &mut impl Write,
) -> Result<()> {
    let mut content = String::new();
    io::stdin()
        .lock()
        .take(MAX_CONFIG_BYTES as u64 + 1)
        .read_to_string(&mut content)?;
    let client = connect(managers).await?;
    let version = client
        .set_config(kind, current, content, why.to_owned(), BUDGET)
        .await?;
    writeln!(stdout, "version={version}")?;
    Ok(())
}

async fn clients(managers: &str, stdout: &mut impl Write) -> Result<()> {
    let client = connect(managers).await?;
    let request = ListSessions {
        cluster: client.cluster(),
    };
    let list = client.call(&request, BUDGET).await?;
    writeln!(stdout, "complete={}", list.complete)?;
    for session in list.sessions {
        writeln!(
            stdout,
            "{} kind={} universal={} idle={}s {}",
            session.client,
            session.kind,
            session.universal,
            session.idle_micros / 1_000_000,
            session.description
        )?;
    }
    Ok(())
}

async fn label(
    managers: &str,
    universal: &str,
    changes: &[String],
    stdout: &mut impl Write,
) -> Result<()> {
    let (mut set, mut remove) = (Vec::new(), Vec::new());
    for change in changes {
        if let Some(key) = change.strip_prefix('-') {
            remove.push(key.to_owned());
        } else if let Some((key, value)) = change.split_once('=') {
            set.push(Label {
                key: key.to_owned(),
                value: value.to_owned(),
            });
        } else {
            return Err(invalid("expected a label as KEY=VALUE or -KEY"));
        }
    }
    let client = connect(managers).await?;
    let request = TagClients {
        cluster: client.cluster(),
        universal: universal.to_owned(),
        set,
        remove,
    };
    for label in client.call(&request, BUDGET).await?.labels {
        writeln!(stdout, "{}={}", label.key, label.value)?;
    }
    Ok(())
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

/// False if the command worked, but found a problem in the cluster.
pub(super) fn run(args: &[String], stdout: &mut impl Write) -> Result<bool> {
    let mut healthy = true;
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
        ("check", [managers, limit @ ..]) if limit.len() <= 1 => {
            let limit = limit.first().map(|v| number(v, "SECONDS")).transpose()?;
            let routing = client_runtime()?.block_on(check(managers, limit))?;
            healthy = problems(&routing.0, stdout)?;
            if healthy && !routing.1 {
                writeln!(stdout, "but not for long enough yet")?;
                healthy = false;
            }
        }
        ("export", [managers]) => {
            let state = client_runtime()?
                .block_on(async { connect(managers).await?.export(BUDGET).await })?;
            stdout.write_all(&state)?;
            writeln!(stdout)?;
        }
        ("import", [managers]) => {
            let state = read_export()?.into();
            let version = client_runtime()?
                .block_on(async { connect(managers).await?.import(state, BUDGET).await })?;
            writeln!(stdout, "version={}", version.get())?;
        }
        ("configs", [managers]) => client_runtime()?.block_on(configs(managers, stdout))?,
        ("config", [managers, kind, version @ ..]) if version.len() <= 1 => {
            let version = version.first();
            let version = version.map(|v| number(v, "VERSION")).transpose()?;
            client_runtime()?.block_on(config(managers, kind, version, stdout))?;
        }
        ("configure", [managers, kind, current, why @ ..]) if why.len() <= 1 => {
            let current = number(current, "CURRENT")?;
            let why = why.first().map_or("", String::as_str);
            client_runtime()?.block_on(configure(managers, kind, current, why, stdout))?;
        }
        ("clients", [managers]) => client_runtime()?.block_on(clients(managers, stdout))?,
        ("label", [managers, universal, changes @ ..]) => {
            client_runtime()?.block_on(label(managers, universal, changes, stdout))?;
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
    Ok(healthy)
}
