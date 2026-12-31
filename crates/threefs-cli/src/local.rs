//! A complete cluster of one process in one directory, for the client
//! commands: replicated chains, metadata and nothing else.

use std::io::{Read, Write};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use threefs_client::ReplicatedStore;
use threefs_client::fs::{ChainTables, StoredFiles};
use threefs_core::{
    ChainId, ChainTableId, ChainTableVersion, ClientId, Result, StatusCode, ThreeFsError,
};
use threefs_meta::{FixedChains, LogOptions, MetaStore, PartitionedKv, StoreOptions, SystemClock};
use threefs_proto::services::{DEFAULT_CHUNK, Layout};
use threefs_storage::LocalChain;

/// Appended to the usage of each command.
pub const ABOUT: &str = "\
DIR holds a whole cluster on this machine: four chains with three replicas
each, and the metadata. The first use creates it. One process at a time can
use a DIR.";

pub const CHAINS: u32 = 4;
const TABLE: ChainTableId = ChainTableId(1);
const VERSION: ChainTableVersion = ChainTableVersion(1);
const RETRY: Duration = Duration::from_secs(10);

pub type Chains = Arc<ReplicatedStore<LocalChain>>;
pub type Meta = MetaStore<PartitionedKv, StoredFiles<Chains>>;

pub fn invalid(message: impl Into<String>) -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, message)
}

pub fn chain_ids() -> Vec<ChainId> {
    (1..=CHAINS).map(ChainId).collect()
}

pub fn client_id() -> ClientId {
    // Only one process uses a cluster at a time, so its start identifies it.
    let started = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    ClientId(started.as_nanos())
}

pub async fn chains(dir: &str) -> Result<Chains> {
    if dir.is_empty() {
        return Err(invalid("DIR is empty"));
    }
    let mut chains = Vec::new();
    for id in chain_ids() {
        let path = Path::new(dir).join(format!("chain-{}", id.get()));
        chains.push((id, Arc::new(LocalChain::open(&path).await?)));
    }
    Ok(Arc::new(ReplicatedStore::new(chains, RETRY)))
}

pub async fn files(dir: &str) -> Result<(Meta, Chains, ChainTables)> {
    let store = chains(dir).await?;
    let tables = ChainTables::default();
    tables.insert(TABLE, VERSION, chain_ids());
    let fixed = FixedChains {
        table: TABLE,
        version: VERSION,
        chains: CHAINS,
    };
    let kv = PartitionedKv::open(&Path::new(dir).join("meta"), 256, LogOptions::default())?;
    let meta = MetaStore::open(
        kv,
        StoredFiles::new(store.clone(), tables.clone(), 16),
        fixed,
        SystemClock,
        Layout::template(TABLE, DEFAULT_CHUNK, CHAINS),
        StoreOptions::default(),
    )
    .await?;
    Ok((meta, store, tables))
}

/// Read standard input, up to a limit.
pub fn input(limit: usize) -> Result<Bytes> {
    let mut data = Vec::new();
    std::io::stdin()
        .lock()
        .take(limit as u64 + 1)
        .read_to_end(&mut data)?;
    if data.len() > limit {
        return Err(invalid(format!("the input is larger than {limit} bytes")));
    }
    Ok(data.into())
}

pub fn run<T>(work: impl Future<Output = Result<T>>) -> Result<T> {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(work)
}

pub fn asks_for_help(args: &[String]) -> bool {
    matches!(args, [only] if matches!(only.as_str(), "-h" | "--help" | "help"))
}

pub fn help(out: &mut impl Write, usage: &str) -> Result<()> {
    writeln!(out, "{usage}\n\n{ABOUT}")?;
    Ok(())
}

pub fn strings(args: &[String]) -> Vec<&str> {
    args.iter().map(String::as_str).collect()
}
