//! Metadata server command.

use std::io::Write;
use std::net::SocketAddr;
use std::path::Path;
use std::str::FromStr;
use std::time::Duration;

use threefs_core::{ChainTableId, ChainTableVersion, Result, StatusCode, ThreeFsError};
use threefs_meta::{
    FixedChains, LogOptions, MetaServer, MetaStore, NoStorage, PartitionedKv, StoreOptions,
    SystemClock,
};
use threefs_proto::services::{DEFAULT_CHUNK, Layout};
use tokio::runtime::Builder;

const USAGE: &str = "\
Usage: threefs meta serve DIR ADDR CHAINS [STRIPE [CHUNK]]

Serve file system metadata from DIR on ADDR, such as 127.0.0.1:7000. New files
use up to STRIPE of the CHAINS chains in table 1, and chunks of CHUNK bytes. An
existing DIR keeps its default stripe and chunk size. One process serves a DIR,
and holds all of its metadata in memory.

The service trusts the user in each request and has no encryption. Only expose
ADDR to trusted clients.

This command does not connect to chunk storage yet. Names, attributes and
recorded lengths work. The data of removed files stays in storage, and a request
that needs a stored length fails with Unavailable.";

const TABLE: ChainTableId = ChainTableId(1);
const PARTITIONS: usize = 256;
const MAINTENANCE: Duration = Duration::from_secs(10);

fn invalid(message: &str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, message)
}

fn number<T: FromStr>(value: &str, field: &str) -> Result<T> {
    value
        .parse()
        .map_err(|_| invalid(&format!("invalid {field}")))
}

struct Serve<'a> {
    dir: &'a str,
    addr: SocketAddr,
    chains: u32,
    layout: Layout,
}

fn parse(args: &[String]) -> Result<Serve<'_>> {
    let (dir, addr, chains, rest) = match args {
        [op, dir, addr, chains, rest @ ..] if op == "serve" && rest.len() <= 2 => {
            (dir, addr, chains, rest)
        }
        _ => return Err(invalid(USAGE)),
    };
    let chains: u32 = number(chains, "CHAINS")?;
    if dir.is_empty() || chains == 0 {
        return Err(invalid(USAGE));
    }
    let stripe = match rest.first() {
        Some(stripe) => number(stripe, "STRIPE")?,
        None => chains.min(16),
    };
    let chunk = match rest.get(1) {
        Some(chunk) => number(chunk, "CHUNK")?,
        None => DEFAULT_CHUNK,
    };
    let layout = Layout::template(TABLE, chunk, stripe);
    layout.validate()?;
    Ok(Serve {
        dir,
        addr: number(addr, "ADDR")?,
        chains,
        layout,
    })
}

async fn start(serve: Serve<'_>) -> Result<MetaServer> {
    let kv = PartitionedKv::open(Path::new(serve.dir), PARTITIONS, LogOptions::default())?;
    let chains = FixedChains {
        table: TABLE,
        version: ChainTableVersion(1),
        chains: serve.chains,
    };
    let options = StoreOptions::default();
    let store = MetaStore::open(kv, NoStorage, chains, SystemClock, serve.layout, options).await?;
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
        ] {
            let error = run(&args(line), &mut Vec::new()).unwrap_err();
            assert_eq!(error.code(), StatusCode::InvalidArgument, "{line}");
        }
        let line = args("serve dir 127.0.0.1:0 40");
        let serve = parse(&line).unwrap();
        assert_eq!(
            (serve.layout.stripe_size, serve.layout.chunk_size),
            (16, DEFAULT_CHUNK)
        );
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
}
