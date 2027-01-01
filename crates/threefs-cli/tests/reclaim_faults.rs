//! Collectors and the erasure coding worker on nearly full disks, while random
//! processes and disks fail. Writers use the client library, so this needs no
//! mounts.
//!
//! In the end, everything confirmed must be there, every chunk must have an
//! owner, and after everything is removed, all space must be free again.

#![cfg(all(target_os = "linux", feature = "fuse"))]

mod audit;
mod fault_site;
mod ports;

use std::collections::{BTreeMap, BTreeSet};
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use audit::{Audit, audit, free};
use bytes::Bytes;
use fault_site::{BROKEN, Kind, Rng, Setup, Site};
use threefs_chunk::EngineConfig;
use threefs_client::blobkv::PutValue;
use threefs_client::fs::RemoteMeta;
use threefs_client::kvcache::{BlobKey, ReadBlob, WriteBlob};
use threefs_client::{
    BlobKvClient, BlobKvConfig, Cluster, ClusterConfig, FsClient, FsConfig, KvCacheClient,
    KvCacheConfig, NetworkStore, OpenOptions, Placement, Spread, system_clock,
};
use threefs_core::{ChainId, ClientId, Gid, Result, StatusCode, ThreeFsError, Uid, UserInfo};
use threefs_gc::{
    BlobCollector, BlobRules, CacheCollector, CacheRules, FileCollector, FileRules, NotTracked,
    Recency,
};
use threefs_proto::services::{Access, PathAt, RemoveKind};
use threefs_storage::ManagedMembership;

const CHAINS: usize = 4;
/// Storage calls repeat for a minute. A large write has to begin its last one
/// within half of this, and that one must end before its parts expire.
const GRACE: Duration = Duration::from_secs(150);

type Store = Arc<NetworkStore<ManagedMembership>>;

fn number<T: FromStr>(name: &str, default: T) -> T {
    std::env::var(name).map_or(default, |text| text.parse().ok().expect("a number"))
}

/// Length and seed of some contents.
type Data = (usize, u64);

/// Different at every position and for every seed.
fn pattern((len, seed): Data) -> Bytes {
    let word = |i: usize| ((i / 8 + 1) as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ (seed << 7);
    (0..len).map(|i| word(i).to_le_bytes()[i % 8]).collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Space {
    /// Files that are written once, under a new name each time.
    Files,
    /// Blobs that nobody evicts, replaced in place.
    Kept,
    /// Blobs of which a collector keeps only the newest.
    Evicted,
    Values,
}

/// A connection of its own, so that open files end with it.
struct Client {
    files: FsClient<RemoteMeta, Store>,
    kept: Arc<KvCacheClient<Store>>,
    evicted: KvCacheClient<Store>,
    values: Arc<BlobKvClient<Store>>,
    cluster: Cluster,
}

fn root() -> UserInfo {
    UserInfo {
        uid: Uid(0),
        gid: Gid(0),
        groups: Vec::new(),
    }
}

fn chains() -> Vec<ChainId> {
    (1..=CHAINS as u32).map(ChainId).collect()
}

impl Client {
    async fn new(managers: &str, id: u128) -> Result<Self> {
        let managers = managers.split(',').map(str::to_owned).collect();
        let cluster = Cluster::connect(managers, ClusterConfig::default()).await?;
        let config = FsConfig {
            stripe_from: Some(128 << 10),
            ..FsConfig::default()
        };
        let (store, tables) = (cluster.store().clone(), cluster.tables().clone());
        let files = FsClient::start(cluster.metadata(), store.clone(), tables, config).await?;
        let cache = |table: &str| {
            let placement = Placement::new(chains(), 3, Spread::Key)?;
            let config = KvCacheConfig {
                orphan_grace: GRACE,
                ..KvCacheConfig::new(table, placement)
            };
            KvCacheClient::new(store.clone(), ClientId(id), config)
        };
        let config = BlobKvConfig {
            write_grace: GRACE,
            ..BlobKvConfig::new(*b"values\0\0\0\0\0\0\0\0\0\0", chains(), chains())
        };
        Ok(Self {
            files,
            kept: Arc::new(cache("kept")?),
            evicted: cache("evicted")?,
            values: Arc::new(BlobKvClient::new(store.clone(), ClientId(id), config)?),
            cluster,
        })
    }

    fn cache(&self, space: Space) -> &KvCacheClient<Store> {
        match space {
            Space::Evicted => &self.evicted,
            _ => &self.kept,
        }
    }

    async fn write(&self, space: Space, name: &str, data: Data) -> Result<()> {
        let data = pattern(data);
        match space {
            Space::Files => {
                let options = OpenOptions::new(Access::ReadWrite).create(0o644);
                let at = PathAt::root(name.to_owned());
                let file = self.files.open(&root(), at, options).await?;
                let written = file.write_at(0, data).await;
                file.close().await?;
                written.map(drop)
            }
            Space::Kept | Space::Evicted => {
                let mut blob = WriteBlob::new(BlobKey::root(name.to_owned()), data);
                blob.overwrite = true;
                self.cache(space).write(&[blob]).await.remove(0).map(drop)
            }
            Space::Values => {
                let value = PutValue::new(name.to_owned(), data);
                self.values.put(&[value], true).await.remove(0).map(drop)
            }
        }
    }

    async fn read(&self, space: Space, name: &str) -> Result<Option<Bytes>> {
        match space {
            Space::Files => {
                let at = PathAt::root(name.to_owned());
                let options = OpenOptions::new(Access::Read);
                let file = match self.files.open(&root(), at, options).await {
                    Err(error) if error.code() == StatusCode::NotFound => return Ok(None),
                    opened => opened?,
                };
                let data = file.read_at(0, 32 << 20).await;
                file.close().await?;
                data.map(Some)
            }
            Space::Kept | Space::Evicted => {
                let read = ReadBlob {
                    key: BlobKey::root(name.to_owned()),
                    len_hint: 0,
                };
                let found = self.cache(space).read(&[read]).await.remove(0)?;
                Ok(found.map(|blob| blob.data))
            }
            Space::Values => {
                let found = self.values.get(&[name.to_owned().into()]).await.remove(0)?;
                Ok(found.map(|value| value.data))
            }
        }
    }

    async fn remove(&self, space: Space, name: &str) -> Result<()> {
        match space {
            Space::Files => {
                let at = PathAt::root(name.to_owned());
                match self.files.remove(&root(), at, RemoveKind::Any).await {
                    Err(error) if error.code() == StatusCode::NotFound => Ok(()),
                    removed => removed.map(drop),
                }
            }
            Space::Kept | Space::Evicted => {
                let key = BlobKey::root(name.to_owned());
                self.cache(space).remove(&[key]).await.remove(0).map(drop)
            }
            Space::Values => {
                let key = name.to_owned().into();
                self.values.delete(&[key]).await.remove(0).map(drop)
            }
        }
    }
}

/// What a key may hold. More than one thing after a call without an answer,
/// until a later one succeeds.
type Model = BTreeMap<(Space, String), BTreeSet<Option<Data>>>;

/// Shared by all writers.
#[derive(Default)]
struct Shared {
    stop: AtomicBool,
    done: AtomicUsize,
    refused: AtomicUsize,
    unclear: AtomicUsize,
}

/// Errors that faults explain. Anything else is a mistake.
fn expected(error: &ThreeFsError) -> bool {
    matches!(
        error.code(),
        StatusCode::NoSpace
            | StatusCode::TimedOut
            | StatusCode::Unavailable
            | StatusCode::TransactionConflict
    )
}

fn check(at: &(Space, String), found: Option<&Bytes>, possible: &BTreeSet<Option<Data>>) {
    if at.0 == Space::Evicted && found.is_none() {
        return;
    }
    let same = |data: &Option<Data>| match (data, found) {
        (None, None) => true,
        (Some(data), Some(found)) => data.0 == found.len() && pattern(*data) == *found,
        _ => false,
    };
    if !possible.iter().any(same) {
        BROKEN.store(true, Ordering::SeqCst);
        let found = found.map(Bytes::len);
        panic!("{at:?} has {found:?} bytes, expected one of {possible:?}");
    }
}

async fn work(client: Arc<Client>, writer: u64, seed: u64, shared: Arc<Shared>) -> Model {
    let mut rng = Rng(seed * 1000 + writer);
    let mut model = Model::new();
    let (mut count, mut refused) = (0, 0);
    while !shared.stop.load(Ordering::SeqCst) {
        count += 1;
        let space = *rng.pick(&[Space::Files, Space::Kept, Space::Evicted, Space::Values]);
        let name = match space {
            Space::Files => format!("{writer}-{count}"),
            _ => format!("{writer}-{}", rng.below(60)),
        };
        let len = *rng.pick(&[3_000, 90_000, 700_000, 1_500_000, 3_000_000]);
        let data = (len + rng.below(1000) as usize, rng.next() >> 20);
        let at = (space, name);
        if change(&client, &at, Some(data), &mut model, &shared).await {
            // Stay full, and make room only now and then. What is removed
            // takes a minute or more to become free.
            refused += 1;
            if at.0 == Space::Files {
                change(&client, &at, None, &mut model, &shared).await;
            }
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
        if refused > 20 || rng.below(10) == 0 {
            refused = 0;
            let index = rng.below(model.len().max(1) as u64) as usize;
            if let Some(at) = model.keys().nth(index).cloned() {
                change(&client, &at, None, &mut model, &shared).await;
            }
        }
        let index = rng.below(model.len().max(1) as u64) as usize;
        if let Some((at, possible)) = model.iter().nth(index) {
            match client.read(at.0, &at.1).await {
                // The bytes of an interrupted file are not checked.
                Ok(found) if at.0 != Space::Files || possible.len() == 1 => {
                    check(at, found.as_ref(), possible);
                }
                Ok(_) => {}
                Err(error) => fine(at, "read", &error),
            }
        }
    }
    model
}

fn fine(at: &(Space, String), what: &str, error: &ThreeFsError) {
    if !expected(error) {
        BROKEN.store(true, Ordering::SeqCst);
        panic!("{what} of {at:?}: {error}");
    }
}

/// Whether there was no space.
async fn change(
    client: &Client,
    at: &(Space, String),
    data: Option<Data>,
    model: &mut Model,
    shared: &Shared,
) -> bool {
    let result = match data {
        Some(data) => client.write(at.0, &at.1, data).await,
        None => client.remove(at.0, &at.1).await,
    };
    match result {
        Ok(()) => {
            shared.done.fetch_add(1, Ordering::Relaxed);
            match data {
                Some(_) => drop(model.insert(at.clone(), [data].into())),
                None => drop(model.remove(at)),
            }
            false
        }
        Err(error) => {
            fine(at, "change", &error);
            let possible = model.entry(at.clone()).or_insert_with(|| [None].into());
            possible.insert(data);
            let full = error.code() == StatusCode::NoSpace;
            let count = if full {
                &shared.refused
            } else {
                &shared.unclear
            };
            count.fetch_add(1, Ordering::Relaxed);
            full
        }
    }
}

/// Collectors with a shorter grace than the commands offer. The commands run
/// as well, and get killed.
async fn collect(client: Arc<Client>) {
    let rules = CacheRules {
        recency: Recency::Created,
        ..CacheRules::default()
    };
    let cache = CacheCollector::new(
        client.kept.clone(),
        NotTracked,
        chains(),
        rules,
        4,
        system_clock(),
    );
    let evicted = Arc::new(client.cache_of_evicted());
    let parts = CacheCollector::new(evicted, NotTracked, chains(), rules, 4, system_clock());
    let rules = BlobRules {
        min_live: 0.5,
        retention: Some(GRACE),
    };
    let values = BlobCollector::new(client.values.clone(), chains(), chains(), rules, 4);
    let rules = FileRules {
        wait: Duration::from_secs(5),
        max_share: 1.0,
    };
    let store = client.cluster.background_store();
    let meta = client.cluster.metadata();
    let files = FileCollector::new(store, meta, chains(), rules, 4, system_clock());
    let (cache, parts) = (cache.unwrap(), parts.unwrap());
    let (values, files) = (values.unwrap(), files.unwrap());
    loop {
        cache.run().await;
        parts.run().await;
        values.run().await;
        files.run().await;
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

impl Client {
    fn cache_of_evicted(&self) -> KvCacheClient<Store> {
        let placement = Placement::new(chains(), 3, Spread::Key).unwrap();
        let config = KvCacheConfig {
            orphan_grace: GRACE,
            ..KvCacheConfig::new("evicted", placement)
        };
        KvCacheClient::new(self.cluster.store().clone(), ClientId(999), config).unwrap()
    }
}

/// Prints how full the replicated chains are, whenever all replicas answer.
async fn sample(client: Arc<Client>, before: BTreeMap<(ChainId, u32), u64>) {
    loop {
        tokio::time::sleep(Duration::from_secs(10)).await;
        let asked = tokio::time::timeout(Duration::from_secs(5), free(&client.cluster));
        if let Ok(Ok(now)) = asked.await {
            let full = before.iter().filter(|(at, _)| at.0.0 <= CHAINS as u32);
            let used: Vec<_> = full
                .filter_map(|(at, before)| Some(100 - 100 * now.get(at)? / before))
                .collect();
            println!("percent in use: {used:?}");
        }
    }
}

/// See the test in `reclaim.rs`.
async fn settled(cluster: &Cluster, full: bool) -> Audit {
    let deadline = Instant::now() + 3 * GRACE;
    loop {
        let late = Instant::now() > deadline;
        match audit(cluster).await {
            Ok(mut found) => {
                if full {
                    let waits = |p: &String| p.ends_with("fragment that no stripe names");
                    found.problems.retain(|problem| !waits(problem));
                }
                if found.problems.is_empty() {
                    return found;
                }
                assert!(!late, "{:#?}", found.problems);
            }
            Err(error) => assert!(!late, "{error}"),
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

#[test]
#[ignore = "takes 6 minutes and 3 GB of disk"]
fn faults_on_full_disks_lose_no_data_and_no_space() {
    let seed = number("THREEFS_FAULT_SEED", 1);
    let seconds = number("THREEFS_FAULT_SECONDS", 60);
    println!("seed {seed}, {seconds} seconds");
    let layout = EngineConfig::with_capacity(1 << 20, 160 << 20).unwrap();
    let forget = ["--forget-minutes".to_owned(), "1".to_owned()];
    let mut site = Site::start(&Setup {
        chains: CHAINS,
        mounts: 0,
        layout: Some(layout),
        storage: forget.to_vec(),
        fragments: 4,
        ..Setup::new("reclaim-faults", seed)
    })
    .expect("no mounts");
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let managers = site.managers.clone();
    let client = |id| runtime.block_on(Client::new(&managers, id)).unwrap();
    let observer = Arc::new(client(100));
    let before = runtime.block_on(free(&observer.cluster)).unwrap();

    let cluster = format!("cluster:{managers}");
    let mut launch = |name: &str, args: &str| {
        let args: Vec<_> = args.split(' ').collect();
        site.launch(name, Kind::Other, &args, "running");
    };
    let impatient = "--cold-after=2 --orphan-after=5 --convert-every=1 --maintain-every=1";
    for name in ["ec1", "ec2"] {
        launch(name, &format!("ec-worker run {managers} {impatient}"));
    }
    let gc = format!("{cluster} --wait=5 --max-share=1 --every=1");
    launch("gc-files", &format!("gc-worker files {gc}"));
    for name in ["gc-cache1", "gc-cache2"] {
        let rules = "evicted --max-bytes=60000000 --every=1";
        launch(name, &format!("gc-worker cache {cluster} {rules}"));
    }
    let rules = "values --min-live=0.7 --every=1";
    launch("gc-values", &format!("gc-worker blobs {cluster} {rules}"));
    let collector = runtime.spawn(collect(observer.clone()));

    let shared = Arc::new(Shared::default());
    let writers: Vec<_> = (0..6)
        .map(|writer| {
            let client = Arc::new(client(u128::from(writer) + 1));
            runtime.spawn(work(client, writer, seed, shared.clone()))
        })
        .collect();
    let sampler = runtime.spawn(sample(observer.clone(), before.clone()));
    site.torment(Duration::from_secs(seconds));
    sampler.abort();
    site.relent();
    shared.stop.store(true, Ordering::SeqCst);
    let mut model = Model::new();
    for writer in writers {
        model.extend(runtime.block_on(writer).unwrap());
    }
    let live = model.values().flatten().flatten().map(|data| data.0);
    println!("{} MiB in all keys", live.sum::<usize>() >> 20);
    println!(
        "{} faults, {} changes, {} without space, {} without answer, {} keys",
        site.faults,
        shared.done.load(Ordering::Relaxed),
        shared.refused.load(Ordering::Relaxed),
        shared.unclear.load(Ordering::Relaxed),
        model.len()
    );
    site.heal(Duration::from_secs(240));
    site.note("checking");
    let now = runtime.block_on(free(&observer.cluster)).unwrap();
    for (at, before) in &before {
        println!("{at:?}: {} of {} MiB free", now[at] >> 20, before >> 20);
    }

    runtime.block_on(async {
        let verify = async |when: &str| {
            for (at, possible) in &model {
                if at.0 == Space::Files && possible.len() > 1 {
                    continue;
                }
                let found = observer.read(at.0, &at.1).await;
                let found = found.unwrap_or_else(|error| panic!("{when}: {at:?}: {error}"));
                check(at, found.as_ref(), possible);
            }
        };
        verify("after healing").await;
        let found = settled(&observer.cluster, true).await;
        println!("{:?}", found.owned);
        verify("after collection").await;
        for (space, name) in model.keys() {
            observer.remove(*space, name).await.unwrap();
        }
        let start = Instant::now();
        loop {
            let now = free(&observer.cluster).await.unwrap();
            let missing = |(at, &free): (_, &u64)| free.saturating_sub(now[at]);
            let missing: u64 = before.iter().map(missing).sum();
            if missing == 0 {
                break;
            }
            let found = audit(&observer.cluster).await.unwrap();
            assert!(
                start.elapsed() < 4 * GRACE,
                "{missing} bytes are missing: {found:?}"
            );
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
        println!("all space is back after {:?}", start.elapsed());
        assert_eq!(settled(&observer.cluster, false).await, Audit::default());
    });
    collector.abort();
    drop(runtime);
    site.passed();
}
