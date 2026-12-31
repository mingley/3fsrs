//! Closed-loop echo microbenchmark. Times are wall time, including scheduling,
//! serialization, CRCs and readback checks. Simulated delays consume virtual
//! time, so simulator rates measure test throughput, not network capacity.
//!
//! By default everything shares one thread, like a deterministic test. Pass a
//! number of runtime threads to measure sockets only, with the client and the
//! server scheduled across threads and calls spread over several connections.

use std::time::{Duration, Instant};

use bytes::Bytes;
use threefs_core::{NodeId, Result, StatusCode, ThreeFsError};
use threefs_net::{
    CertificateAuthority, Identity, Protection, Role, Security, ServerLimits, SimNetwork,
    TcpServer, TcpTransport, Transport,
};
use threefs_proto::MessagePacket;
use threefs_proto::services::{EcEcho, EcEchoResponse, RpcRequest};
use tokio::task::JoinSet;

const CLIENT: NodeId = NodeId(1);
const SERVER: NodeId = NodeId(2);

fn echo(packet: MessagePacket) -> Result<MessagePacket> {
    let req = EcEcho::decode_request(&packet)?;
    EcEcho::encode_response(
        &packet,
        Ok(EcEchoResponse {
            message: req.message,
        }),
    )
}

async fn run(
    client: impl Transport + Clone + 'static,
    concurrency: usize,
    count: usize,
    size: usize,
) -> Result<(Duration, Vec<Duration>)> {
    let mut tasks = JoinSet::new();
    let start = Instant::now();
    for worker in 0..concurrency {
        let client = client.clone();
        tasks.spawn(async move {
            let req = EcEcho {
                message: Bytes::from(vec![worker as u8; size]),
            };
            let mut times = Vec::with_capacity(count.div_ceil(concurrency));
            for id in (worker..count).step_by(concurrency) {
                let begin = Instant::now();
                let request = req.encode_request(id as u64)?;
                let reply = client.call(SERVER, request).await?;
                let received = EcEcho::decode_response(id as u64, &reply)?;
                if received.message != req.message {
                    return Err(ThreeFsError::new(
                        StatusCode::ChecksumMismatch,
                        "echo mismatch",
                    ));
                }
                times.push(begin.elapsed());
            }
            Ok(times)
        });
    }
    let mut samples = Vec::with_capacity(count);
    while let Some(result) = tasks.join_next().await {
        samples.extend(result.map_err(std::io::Error::other)??);
    }
    assert_eq!(samples.len(), count);
    Ok((start.elapsed(), samples))
}

async fn measure(
    name: &str,
    client: impl Transport + Clone + 'static,
    concurrency: usize,
    count: usize,
    size: usize,
) -> Result<()> {
    let warmup = count.clamp(concurrency, 256);
    run(client.clone(), concurrency, warmup, size).await?;
    let (elapsed, mut samples) = run(client, concurrency, count, size).await?;
    samples.sort_unstable();
    let us = |p: usize| samples[(count * p).div_ceil(100) - 1].as_secs_f64() * 1e6;
    let rate = count as f64 / elapsed.as_secs_f64();
    let mib_s = rate * (size * 2) as f64 / 1048576.0;
    println!(
        "{name},{size},{concurrency},{warmup},{count},{:.6},{rate:.1},{mib_s:.2},{:.2},{:.2},{:.2},{:.2}",
        elapsed.as_secs_f64(),
        us(50),
        us(95),
        us(99),
        us(100)
    );
    Ok(())
}

fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let mut param = |default| {
        args.next()
            .map(|s| s.parse::<usize>())
            .unwrap_or(Ok(default))
    };
    let count = param(10000)?;
    let size = param(4096)?;
    let concurrency = param(8)?;
    let threads = param(0)?;
    let connections = param(1)?;
    let protection = match args.next().as_deref() {
        None | Some("open") => None,
        Some("handshake") => Some(Protection::Handshake),
        Some("encrypted") => Some(Protection::Encrypted),
        Some(_) => return Err("protection must be open, handshake or encrypted".into()),
    };
    if args.next().is_some()
        || !(1..=10_000_000).contains(&count)
        || size > 4 * 1024 * 1024
        || !(1..=64).contains(&concurrency)
        || concurrency > count
        || threads > 64
        || !(1..=32).contains(&connections)
    {
        return Err("usage: rpc_bench [calls 1..10000000] [bytes 0..4194304] [concurrency 1..min(calls,64)] [threads 0..64, 0 = current thread] [connections 1..32] [open|handshake|encrypted]".into());
    }
    let mut runtime = match threads {
        0 => tokio::runtime::Builder::new_current_thread(),
        _ => tokio::runtime::Builder::new_multi_thread(),
    };
    if threads > 0 {
        runtime.worker_threads(threads);
    }
    // Spawn the driver so that it runs on a worker, not on the blocked thread.
    runtime.enable_all().build()?.block_on(async move {
        tokio::spawn(bench(
            count,
            size,
            concurrency,
            threads,
            connections,
            protection,
        ))
        .await
    })??;
    Ok(())
}

async fn bench(
    count: usize,
    size: usize,
    concurrency: usize,
    threads: usize,
    connections: usize,
    protection: Option<Protection>,
) -> Result<()> {
    println!(
        "transport,bytes,concurrency,warmup,calls,seconds,rpc_s,bidirectional_MiB_s,p50_us,p95_us,p99_us,max_us"
    );
    if threads == 0 && connections == 1 {
        let sim = SimNetwork::new(42, Default::default())?;
        let client = sim.bind(CLIENT, echo)?;
        let _server = sim.bind(SERVER, echo)?;
        measure("simulation", client, concurrency, count, size).await?;
    }
    let (client, server) = match protection {
        None => Default::default(),
        Some(protection) => certificates(protection)?,
    };
    let addr = ([127, 0, 0, 1], 0).into();
    let echo = |_: Option<Identity>, packet| async move { echo(packet) };
    let server = TcpServer::bind_secure(addr, ServerLimits::default(), &server, echo).await?;
    let addr = server.local_addr();
    let role = Role::Worker;
    let tcp = TcpTransport::connect_secure(&client, CLIENT, SERVER, true, role, addr, connections)
        .await?;
    measure("loopback", tcp, concurrency, count, size).await?;
    Ok(())
}

/// Client and server of a new cluster.
fn certificates(protection: Protection) -> Result<(Security, Security)> {
    let dir = std::env::temp_dir().join(format!("rpc-bench-{}", std::process::id()));
    let authority = CertificateAuthority::create(&dir.join("ca"))?;
    let load = |node| {
        let role = Role::Worker;
        let path = dir.join(format!("{node}"));
        authority.issue(Identity { role, node }, 1, &path)?;
        Security::open(&path, protection)
    };
    let loaded = (load(CLIENT)?, load(SERVER)?);
    std::fs::remove_dir_all(&dir)?;
    Ok(loaded)
}
