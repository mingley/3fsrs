//! Single-authority management for local development. The network endpoint
//! exposes routing reads only. Mutations require exclusive access to the store.

use std::fs;
use std::io::{self, Read, Write};
use std::net::SocketAddr;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use threefs_core::{NodeId, Result, RoutingInfoVersion, StatusCode, ThreeFsError};
use threefs_mgmtd::{
    Authority, Command, FileStore, Lease, RoutingService, SteadyClock, decode_snapshot,
};
use threefs_net::{TcpServer, TcpTransport, Transport};
use threefs_proto::services::{GetRoutingInfo, RpcRequest};
use tokio::runtime::Builder;

const PRIMARY: NodeId = NodeId(1);
const LEASE_MICROS: u64 = 10_000_000;
const MAX_COMMAND_BYTES: u64 = 64 * 1024;
const USAGE: &str = "\
Usage: threefs mgmtd serve DIR ADDR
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
    serde_json::to_writer(&mut *stdout, &snapshot)
        .map_err(|err| ThreeFsError::new(StatusCode::Internal, err.to_string()))?;
    writeln!(stdout)?;
    Ok(())
}

fn apply(dir: &str, stdout: &mut impl Write) -> Result<()> {
    let mut input = Vec::new();
    io::stdin()
        .lock()
        .take(MAX_COMMAND_BYTES + 1)
        .read_to_end(&mut input)?;
    if input.len() as u64 > MAX_COMMAND_BYTES {
        return Err(invalid("management command exceeds 64 KiB"));
    }
    let command: Command = serde_json::from_slice(&input)
        .map_err(|err| invalid(&format!("invalid management command: {err}")))?;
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
