//! `threefs storage format` and `threefs storage run`: one networked storage
//! server that follows the replicated managers.

use std::io::{self, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use threefs_chunk::EngineConfig;
use threefs_core::{NodeId, Result, StatusCode, TargetId, ThreeFsError};
use threefs_mgmtd::{ManagerClient, SteadyClock};
use threefs_net::{Security, ServerLimits};
use threefs_storage::{
    DEFAULT_LAYOUT, DISK_THREADS, ManagedMembership, StorageConfig, StorageServer, TargetPath,
    TargetStatus, format_target,
};
use tokio::runtime::Builder;
use tokio::signal::unix::{Signal, SignalKind, signal};

use super::{invalid, number};
use crate::metrics;

const PEER_TIMEOUT: Duration = Duration::from_secs(5);
/// Longer than any healthy disk takes, even for a sync under load.
const DISK_TIMEOUT: Duration = Duration::from_secs(10);
/// Leaves almost all of any disk to requests.
const SCRUB_MIB: u64 = 10;
/// Clients repeat a request for minutes at most.
const FORGET_MINUTES: u32 = 60;
/// How often to look for changes worth a line on standard error.
const WATCH: Duration = Duration::from_millis(500);

pub(super) const USAGE: &str = "\
Networked storage servers, one process per host:

       threefs storage format DIR CLUSTER TARGET [--max-chunk-kib N] [--gib N]
       threefs storage run MANAGERS CLUSTER NODE TARGET=DIR [TARGET=DIR ...]
           [--client ADDR] [--peer ADDR] [--advertise CLIENT,PEER]
           [--connections N] [--peer-connections N] [--scrub-mib N]
           [--forget-minutes N] [--allow-remote]

Format an empty directory once for each target. TARGET is a number that is
unique in the cluster, and CLUSTER is the number the managers were formatted
with. A target holds --gib GiB (default 16) of chunks up to --max-chunk-kib KiB, a
multiple of 4 up to 1024. This cannot be changed later. A chunk takes up its data
and 62 bytes for each client channel that changed it, rounded up to 4 KiB, or by
up to 1/16 above 64 KiB. The default of 1024 fits every chunk. The smallest such
limit in a chain is that of its chunks, and a target with a smaller one than that
cannot join it. MANAGERS is a comma-separated list of their addresses.

Run serves clients on one address (default 127.0.0.1:7800) and replicates with
other storage servers on another (default 127.0.0.1:7801). It prints
`listening CLIENT PEER` once it is registered. A new target serves after
`threefs mgmtd send` made it part of a chain. Restart a server with the same
addresses, as others are refused until its last lease has ended. SIGINT or
SIGTERM finishes current requests and hands over. A second one exits at once.
SIGUSR1 is described below.

Without a certificate, see threefs auth --help, anyone who can connect can read
and change all data. Addresses must then be on the loopback interface unless
--allow-remote confirms that the network is trusted. Let clients reach the
first address only. With 0.0.0.0, advertise addresses that others can use.
All addresses are numeric.

A disk that fails a sync, or takes more than 10 s for any operation, leaves
its chain at once. So does one that rejects a write for any reason but a lack of
space, or damages 16 chunks within an hour, and a target that gives other servers
no answer for that long or has lost the connection to one of them, unless it is
the last one of its chain. The other targets keep serving.

A server starts without the targets whose disk is missing or cannot be read, if
any is left. Standard error names each, and its directory is not touched.
Such a target waits for you as described below, also if the disk appears later. But
a server does not start if a directory holds the disk of another target or cluster,
if another process uses a disk, or if the managers know another or a newer disk of
a target. It also starts without targets that take longer than 10 s to open, even if
none is left. Standard error says that they are `still being opened`, and they join
by themselves once they are ready.

A target that left returns without a restart. The server opens its directory
again and copies what it missed. After a lost connection or a hang that ended
well this happens by itself, 30 s later and after twice that each further time,
up to 5 times in a row. In all other cases it waits for you, and standard error
says so. Look at the disk first. Then send the server SIGUSR1, which brings back
all such targets, or use `threefs mgmtd send` with DisableTarget and, once
standard error says that the target `returns once it is enabled`, EnableTarget.
In between the server does not use the directory. It accepts only the same disk
again. If that cannot be opened, standard error says why, and you have to ask
once more.

Every target is read once a day, or at --scrub-mib MiB/s (default 10, 0 for
never) if that takes longer. A damaged chunk is restored from another replica.
Standard error tells how many there were.

A removed chunk leaves a record of 4 KiB that tells repeated requests from new
ones. It is erased after --forget-minutes (default 60, 0 for never) or that long
after a restart, but not while a replica of the chain catches up. A client that
repeats a request for longer than that could apply it twice.";

struct Options {
    managers: Vec<String>,
    config: StorageConfig,
}

pub(super) fn format(args: &[String]) -> Result<()> {
    let (mut max_chunk_kib, mut gib) = (DEFAULT_LAYOUT.max_chunk >> 10, 16);
    let mut plain = Vec::new();
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        let option = match arg.as_str() {
            "--max-chunk-kib" => &mut max_chunk_kib,
            "--gib" => &mut gib,
            _ if arg.starts_with("--") => return Err(invalid(&format!("unknown option {arg}"))),
            _ => {
                plain.push(arg.as_str());
                continue;
            }
        };
        let value = args
            .next()
            .ok_or_else(|| invalid(&format!("{arg} needs a value")))?;
        *option = number(value, arg)?;
    }
    let [dir, cluster, target] = plain[..] else {
        return Err(invalid(USAGE));
    };
    if dir.is_empty() {
        return Err(invalid("missing target directory"));
    }
    let cluster = cluster_id(cluster)?;
    let layout = layout(max_chunk_kib, gib)?;
    format_target(Path::new(dir), cluster, target_id(target)?, layout)
}

fn layout(max_chunk_kib: u32, gib: u32) -> Result<EngineConfig> {
    if !max_chunk_kib.is_multiple_of(4) || !(4..=1024).contains(&max_chunk_kib) {
        return Err(invalid(
            "--max-chunk-kib must be a multiple of 4 from 4 to 1024",
        ));
    }
    EngineConfig::with_capacity(max_chunk_kib << 10, u64::from(gib) << 30)
        .map_err(|_| invalid("--gib is out of range"))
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

fn minutes(n: u32) -> Duration {
    Duration::from_secs(60 * u64::from(n))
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
        peer_timeout: PEER_TIMEOUT,
        disk_timeout: DISK_TIMEOUT,
        scrub: SCRUB_MIB << 20,
        forget_after: minutes(FORGET_MINUTES),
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
            "--scrub-mib" => {
                config.scrub = u64::from(number::<u32>(value, arg)?) << 20;
            }
            "--forget-minutes" => config.forget_after = minutes(number(value, arg)?),
            "--connections" => config.client_limits = limits(value)?,
            "--peer-connections" => config.peer_limits = limits(value)?,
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
    if status.full {
        line.push_str(", refuses new data because a replica is full");
    }
    let chunks = &status.chunks;
    if chunks.damaged > 0 {
        line.push_str(&format!(
            ", {} damaged chunks, {} restored, {} open",
            chunks.damaged, chunks.repaired, chunks.open
        ));
    }
    if chunks.passes > 0 {
        line.push_str(&format!(", scrubbed {} times", chunks.passes));
    }
    if let Some(trouble) = &status.trouble {
        line.push_str(&format!(" ({trouble})"));
    }
    line
}

/// Bring back every target that left its chain.
fn reopen(server: &StorageServer<ManagedMembership>) {
    for status in server.status() {
        // Those in service refuse.
        if server.reopen_target(status.target).is_ok() {
            let _ = writeln!(
                io::stderr(),
                "target {}: asked to return",
                status.target.get()
            );
        }
    }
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
    // By default it would end the process.
    let mut returns = signal(SignalKind::user_defined1())?;
    let Options { managers, config } = options;
    let client = ManagerClient::new(config.node, config.cluster, managers)?;
    let security = config.security.clone();
    let client = Arc::new(client.with_security(security.clone()));
    let membership = Arc::new(ManagedMembership::new(client));
    let server = tokio::select! {
        server = StorageServer::start(config, membership, Arc::new(SteadyClock::default())) => server?,
        () = stop.requested() => return Ok(()),
    };
    let status = Arc::new(Mutex::new(server.status()));
    let watched = Arc::clone(&status);
    let _metrics = metrics::serve(&security, move |out| {
        metrics::storage(out, &watched.lock().unwrap());
    })
    .await?;
    let (client, peer) = server.addresses();
    writeln!(stdout, "listening {client} {peer}")?;
    stdout.flush()?;
    let mut known: Vec<String> = Vec::new();
    loop {
        let latest = server.status();
        let current: Vec<_> = latest.iter().map(describe).collect();
        *status.lock().unwrap() = latest;
        for line in current.iter().filter(|line| !known.contains(line)) {
            let _ = writeln!(io::stderr(), "{line}");
        }
        known = current;
        tokio::select! {
            () = tokio::time::sleep(WATCH) => {}
            _ = returns.recv() => {
                reopen(&server);
                // Whoever asked wants to know, even if nothing changes.
                known.clear();
            }
            () = stop.requested() => break,
        }
    }
    tokio::select! {
        result = server.shutdown() => {
            if let Err(error) = result {
                // Just as safe, only slower for the others.
                let _ = writeln!(io::stderr(), "did not stop cleanly: {error}");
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
    fn the_layout_is_chosen_when_a_target_is_formatted() -> Result<()> {
        assert_eq!(layout(1024, 16)?, DEFAULT_LAYOUT);
        let small = layout(4, 3)?;
        assert_eq!((small.max_chunk, small.regions), (4096, 3 << 10));
        // Half a MiB and a header.
        assert_eq!(layout(516, 1)?.region_size(), 16 << 20);
        for (max, gib) in [(4, u32::MAX), (0, 1), (2, 1), (50, 1), (2048, 1), (64, 0)] {
            assert!(layout(max, gib).is_err(), "{max} {gib}");
        }
        for bad in [
            "/none 1 1 --gib",
            "/none 1 1 --slot-kib 4",
            "/none 1",
            "/none 1 1 --gib x",
        ] {
            let args: Vec<_> = bad.split_whitespace().map(str::to_owned).collect();
            assert!(format(&args).is_err(), "{bad}");
        }
        Ok(())
    }

    #[test]
    fn only_loopback_is_served_unless_the_network_is_declared_trusted() -> Result<()> {
        let base = "a:1,b:2 77 3 5=/disk/five 6=/disk/six";
        let config = parsed(base)?;
        assert_eq!((config.cluster, config.node), (77, NodeId(3)));
        assert_eq!(config.targets[1].id, TargetId(6));
        assert_eq!(config.targets[1].path, Path::new("/disk/six"));
        assert!(config.client.ip().is_loopback() && config.peer.ip().is_loopback());
        assert_eq!(config.scrub, 10 << 20);
        assert_eq!(parsed(&format!("{base} --scrub-mib 0"))?.scrub, 0);
        assert_eq!(config.forget_after, Duration::from_secs(3600));
        let never = parsed(&format!("{base} --forget-minutes 0"))?;
        assert!(never.forget_after.is_zero());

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
            "a:1 77 3 5=/disk --gib 16",
            "a:1 77 3 5=/disk --scrub-mib -1",
            "a:1 77 3 5=/disk --unknown 1",
        ] {
            let error = parsed(bad).err().map(|error| error.code());
            assert_eq!(error, Some(StatusCode::InvalidArgument), "{bad}");
        }
        Ok(())
    }
}
