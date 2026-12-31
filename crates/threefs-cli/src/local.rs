//! What the client commands work on: a complete cluster of one process in one
//! directory, or a running cluster behind its managers.

use std::collections::BTreeSet;
use std::hash::{BuildHasher, Hasher, RandomState};
use std::io::{Read, Write};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use threefs_client::fs::{ChainTables, StoredFiles};
use threefs_client::{Cluster, ClusterConfig, NetworkStore, ReplicatedStore};
use threefs_core::{
    ChainId, ChainTableId, ChainTableVersion, ClientId, Result, StatusCode, ThreeFsError,
};
use threefs_meta::{FixedChains, LogOptions, MetaStore, PartitionedKv, StoreOptions, SystemClock};
use threefs_proto::services::{DEFAULT_CHUNK, Layout};
use threefs_storage::{LocalChain, ManagedMembership};

/// Appended to the usage of each command.
pub const ABOUT: &str = "\
DIR holds a whole cluster on this machine: four chains with three replicas
each, and the metadata. The first use creates it. One process at a time can
use a DIR.

In place of DIR, cluster:ADDR[,ADDR ...] names the managers of a running
cluster. Cached blobs and tables then use the chains of chain table 1.";

/// A place that the first argument of a command can name.
pub enum Place<'a> {
    Local(&'a str),
    Cluster(Cluster),
}

/// Has to run on the runtime that does the work.
pub async fn place(name: &str) -> Result<Place<'_>> {
    let Some(managers) = name.strip_prefix("cluster:") else {
        return Ok(Place::Local(name));
    };
    let managers: Vec<_> = managers.split(',').map(str::to_owned).collect();
    if managers.iter().any(String::is_empty) {
        return Err(invalid("expected cluster:ADDR[,ADDR ...]"));
    }
    let mut config = ClusterConfig::default();
    config.storage.security = crate::auth::security()?;
    let cluster = Cluster::connect(managers, config).await?;
    Ok(Place::Cluster(cluster))
}

/// Storage for cached blobs and tables.
pub struct Space<S> {
    pub store: S,
    /// For new data.
    pub chains: Vec<ChainId>,
    /// For the records of BlobKV keys. It never changes, since they could not
    /// be found otherwise.
    pub key_chains: Vec<ChainId>,
    /// Every chain that may hold data.
    pub all_chains: Vec<ChainId>,
    pub client: ClientId,
}

impl Space<Chains> {
    pub fn local(store: Chains) -> Self {
        Self {
            store,
            chains: chain_ids(),
            key_chains: chain_ids(),
            all_chains: chain_ids(),
            client: client_id(),
        }
    }
}

pub type Remote = Arc<NetworkStore<ManagedMembership>>;

impl Space<Remote> {
    pub fn cluster(cluster: &Cluster) -> Result<Self> {
        // Random, because any number of processes can use a cluster.
        let half = || u128::from(RandomState::new().build_hasher().finish());
        let history = cluster.tables().history(TABLE);
        let all: BTreeSet<_> = history.iter().flatten().copied().collect();
        Ok(Self {
            store: Arc::clone(cluster.store()),
            chains: cluster.chains(TABLE)?,
            key_chains: history.into_iter().next().unwrap_or_default(),
            all_chains: all.into_iter().collect(),
            client: ClientId(half() << 64 | half()),
        })
    }
}

pub const CHAINS: u32 = 4;
/// Holds cached blobs, BlobKV tables and new files.
pub const TABLE: ChainTableId = ChainTableId(1);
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
