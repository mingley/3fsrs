//! `threefs storage format` and `threefs storage run`: one networked storage
//! server that follows the replicated managers.

use std::io::{self, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use threefs_chunk::{CHUNKS_PER_GROUP, EngineConfig};
use threefs_core::{NodeId, Result, StatusCode, TargetId, ThreeFsError};
use threefs_mgmtd::{ManagerClient, SteadyClock};
use threefs_net::{Security, ServerLimits};
use threefs_storage::{
    DISK_THREADS, ManagedMembership, StorageConfig, StorageServer, TargetPath, TargetStatus,
    format_target,
};
use tokio::runtime::Builder;
use tokio::signal::unix::{Signal, SignalKind, signal};

use super::{invalid, number};

const PEER_TIMEOUT: Duration = Duration::from_secs(5);
/// Longer than any healthy disk takes, even for a sync under load.
const DISK_TIMEOUT: Duration = Duration::from_secs(10);
/// How often to look for changes worth a line on standard error.
const WATCH: Duration = Duration::from_millis(500);

pub(super) const USAGE: &str = "\
Networked storage servers, one process per host:

       threefs storage format DIR CLUSTER TARGET
       threefs storage run MANAGERS CLUSTER NODE TARGET=DIR [TARGET=DIR ...]
           [--client ADDR] [--peer ADDR] [--advertise CLIENT,PEER]
           [--connections N] [--peer-connections N] [--gib N] [--allow-remote]

Format an empty directory once for each target. TARGET is a number that is
unique in the cluster, and CLUSTER is the number the managers were formatted
with. MANAGERS is a comma-separated list of their addresses.

Run serves clients on one address (default 127.0.0.1:7800) and replicates with
other storage servers on another (default 127.0.0.1:7801). It prints
`listening CLIENT PEER` once it is registered. A new target serves after
`threefs mgmtd send` made it part of a chain. Restart a server with the same
addresses, as others are refused until its last lease has ended. SIGINT or
SIGTERM finishes current requests and hands over. A second one exits at once.

Without a certificate, see threefs auth --help, anyone who can connect can read
and change all data. Addresses must then be on the loopback interface unless
--allow-remote confirms that the network is trusted. Let clients reach the
first address only. With 0.0.0.0, advertise addresses that others can use.
All addresses are numeric.

A disk that fails a sync, or takes more than 10 s for any operation, leaves
its chain at once. The other targets keep serving. Restart the server to use
that disk again.

Each target holds up to 16 GiB, or as many as --gib says when it is first run.
Later runs must repeat the same number.";

struct Options {
    managers: Vec<String>,
    config: StorageConfig,
}

pub(super) fn format(args: &[String]) -> Result<()> {
    let [dir, cluster, target] = args else {
        return Err(invalid(USAGE));
    };
    if dir.is_empty() {
        return Err(invalid("missing target directory"));
    }
    let cluster = cluster_id(cluster)?;
    format_target(Path::new(dir), cluster, target_id(target)?)
}

fn cluster_id(value: &str) -> Result<u64> {
    match number(value, "CLUSTER")? {
        0 => Err(invalid("CLUSTER must not be zero")),
        id => Ok(id),
    }
}

fn target_id(value: &str) -> Result<TargetId> {
    match number(value, "TARGET")? {
        0 => Err(invalid("TARGET must not be zero")),
        id => Ok(TargetId(id)),
    }
}

fn address(value: &str) -> Result<SocketAddr> {
    value
        .parse()
        .map_err(|_| invalid(&format!("expected a numeric address with a port: {value}")))
}

fn limits(value: &str) -> Result<ServerLimits> {
    let connections: u16 = number(value, "number of connections")?;
    let connections = usize::from(connections.max(1));
    Ok(ServerLimits {
        connections,
        // Each idle connection occupies one slot.
        slots: 2 * connections + 64,
    })
}

fn parse(args: &[String], security: Security) -> Result<Options> {
    let mut config = StorageConfig {
        cluster: 0,
        node: NodeId(0),
        client: ([127, 0, 0, 1], 7800).into(),
        peer: ([127, 0, 0, 1], 7801).into(),
        advertise: None,
        // Together below the usual limit of 1024 open files.
        client_limits: limits("512")?,
        peer_limits: limits("256")?,
        targets: Vec::new(),
        engine: EngineConfig::default(),
        peer_timeout: PEER_TIMEOUT,
        disk_timeout: DISK_TIMEOUT,
        background: true,
        security,
    };
    let mut remote = false;
    let mut plain = Vec::new();
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        if !arg.starts_with("--") {
            plain.push(arg.as_str());
            continue;
        }
        if arg == "--allow-remote" {
            remote = true;
            continue;
        }
        let value = args
            .next()
            .ok_or_else(|| invalid(&format!("{arg} needs a value")))?;
        match arg.as_str() {
            "--client" => config.client = address(value)?,
            "--peer" => config.peer = address(value)?,
            "--advertise" => {
                let (client, peer) = value
                    .split_once(',')
                    .ok_or_else(|| invalid("expected --advertise CLIENT,PEER"))?;
                config.advertise = Some((address(client)?, address(peer)?));
            }
            "--connections" => config.client_limits = limits(value)?,
            "--peer-connections" => config.peer_limits = limits(value)?,
            "--gib" => {
                let gib: u32 = number(value, "GiB")?;
                let group = u64::from(config.engine.slot_size) * CHUNKS_PER_GROUP as u64;
                config.engine.groups = u32::try_from((u64::from(gib) << 30) / group)
                    .ok()
                    .filter(|&groups| groups > 0)
                    .ok_or_else(|| invalid("target size out of range"))?;
            }
            _ => return Err(invalid(&format!("unknown option {arg}"))),
        }
    }
    let [managers, cluster, node, targets @ ..] = &plain[..] else {
        return Err(invalid(USAGE));
    };
    config.cluster = cluster_id(cluster)?;
    config.node = NodeId(number(node, "NODE")?);
    if config.node.get() == 0 || targets.is_empty() {
        return Err(invalid(
            "expected a NODE above zero and at least one target",
        ));
    }
    for target in targets {
        let (id, path) = target
            .split_once('=')
            .filter(|(_, path)| !path.is_empty())
            .ok_or_else(|| invalid("expected a target as TARGET=DIR"))?;
        config.targets.push(TargetPath {
            id: target_id(id)?,
            path: PathBuf::from(path),
        });
    }
    let (client, peer) = config.advertise.unwrap_or((config.client, config.peer));
    if client.ip().is_unspecified() || peer.ip().is_unspecified() {
        return Err(invalid("use --advertise with an unspecified address"));
    }
    let local = [config.client, config.peer, client, peer]
        .iter()
        .all(|addr| addr.ip().is_loopback());
    if !local && !remote && config.security.identity().is_none() {
        return Err(invalid(
            "storage needs a certificate to serve beyond this host, see threefs auth --help, or \
             --allow-remote on a trusted network",
        ));
    }
    Ok(Options {
        managers: managers.split(',').map(str::to_owned).collect(),
        config,
    })
}

fn describe(status: &TargetStatus) -> String {
    let mut line = format!("target {}", status.target.get());
    if let Some((chain, version)) = status.epoch {
        line.push_str(&format!(
            ", chain {} version {}",
            chain.get(),
            version.get()
        ));
    }
    line.push_str(match (status.reads, status.writes) {
        (true, true) => ": serves reads and writes",
        (true, false) => ": serves reads",
        _ => ": does not serve",
    });
    if let Some(trouble) = &status.trouble {
        line.push_str(&format!(" ({trouble})"));
    }
    line
}

struct Stop([Signal; 2]);

impl Stop {
    fn new() -> Result<Self> {
        Ok(Self([
            signal(SignalKind::interrupt())?,
            signal(SignalKind::terminate())?,
        ]))
    }

    async fn requested(&mut self) {
        let [interrupt, terminate] = &mut self.0;
        tokio::select! {
            _ = interrupt.recv() => {}
            _ = terminate.recv() => {}
        }
    }
}

async fn serve(options: Options, stdout: &mut impl Write) -> Result<()> {
    let mut stop = Stop::new()?;
    let Options { managers, config } = options;
    let client = ManagerClient::new(config.node, config.cluster, managers)?;
    let client = Arc::new(client.with_security(config.security.clone()));
    let membership = Arc::new(ManagedMembership::new(client));
    let server = tokio::select! {
        server = StorageServer::start(config, membership, Arc::new(SteadyClock::default())) => server?,
        () = stop.requested() => return Ok(()),
    };
    let (client, peer) = server.addresses();
    writeln!(stdout, "listening {client} {peer}")?;
    stdout.flush()?;
    let mut known: Vec<String> = Vec::new();
    loop {
        let current: Vec<_> = server.status().iter().map(describe).collect();
        for line in current.iter().filter(|line| !known.contains(line)) {
            let _ = writeln!(io::stderr(), "{line}");
        }
        known = current;
        tokio::select! {
            () = tokio::time::sleep(WATCH) => {}
            () = stop.requested() => break,
        }
    }
    tokio::select! {
        result = server.shutdown() => {
            if let Err(error) = result {
                // Just as safe, only slower for the others.
                let _ = writeln!(io::stderr(), "stopped without handing over: {error}");
            }
            Ok(())
        }
        () = stop.requested() => Err(ThreeFsError::new(StatusCode::Unavailable, "interrupted")),
    }
}

pub(super) fn run(args: &[String], stdout: &mut impl Write) -> Result<()> {
    let options = parse(args, crate::auth::security()?)?;
    let runtime = Builder::new_multi_thread()
        .max_blocking_threads(DISK_THREADS * (options.config.targets.len() + 1))
        .enable_all()
        .build()?;
    let result = runtime.block_on(serve(options, stdout));
    // A disk that hangs must not keep the process alive.
    runtime.shutdown_background();
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parsed(line: &str) -> Result<StorageConfig> {
        let args: Vec<_> = line.split_whitespace().map(str::to_owned).collect();
        Ok(parse(&args, Security::trusted_network())?.config)
    }

    #[test]
    fn only_loopback_is_served_unless_the_network_is_declared_trusted() -> Result<()> {
        let base = "a:1,b:2 77 3 5=/disk/five 6=/disk/six";
        let config = parsed(base)?;
        assert_eq!((config.cluster, config.node), (77, NodeId(3)));
        assert_eq!(config.targets[1].id, TargetId(6));
        assert_eq!(config.targets[1].path, Path::new("/disk/six"));
        assert!(config.client.ip().is_loopback() && config.peer.ip().is_loopback());
        assert_eq!(parsed(&format!("{base} --gib 16"))?.engine, config.engine);

        let public = "--client 10.0.0.1:1 --peer 10.1.0.1:2";
        assert!(parsed(&format!("{base} {public}")).is_err());
        let config = parsed(&format!("{base} {public} --allow-remote"))?;
        assert_eq!(config.peer, address("10.1.0.1:2")?);
        let any = format!("{base} --client 0.0.0.0:1 --allow-remote");
        assert!(parsed(&any).is_err());
        assert!(parsed(&format!("{any} --advertise 10.0.0.1:1,10.1.0.1:2")).is_ok());
        for bad in [
            "a:1 77 3",
            "a:1 0 3 5=/disk",
            "a:1 77 0 5=/disk",
            "a:1 77 3 0=/disk",
            "a:1 77 3 5=",
            "a:1 77 3 5",
            "a:1 77 3 5=/disk --client",
            "a:1 77 3 5=/disk --client host:1",
            "a:1 77 3 5=/disk --gib 0",
            "a:1 77 3 5=/disk --gib 4294967295",
            "a:1 77 3 5=/disk --unknown 1",
        ] {
            let error = parsed(bad).err().map(|error| error.code());
            assert_eq!(error, Some(StatusCode::InvalidArgument), "{bad}");
        }
        Ok(())
    }
}
