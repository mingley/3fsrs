//! Passes on storage servers that forget removals at the same time. Versions of
//! a key then jump and removed keys vanish from listings.

#[path = "../../threefs-storage/tests/cluster/mod.rs"]
mod cluster;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use cluster::{CHAIN, Cluster, Manager, call, config};
use threefs_chunk::EngineConfig;
use threefs_client::kvcache::{BlobKey, Listed, ReadBlob, WriteBlob};
use threefs_client::{KvCacheClient, KvCacheConfig, NetworkStore, Placement, Spread, WallClock};
use threefs_core::{ChainId, ChunkId, ClientId, Result};
use threefs_gc::{AccessTimes, CacheCollector, CacheReport, CacheRules, Read, Recency};
use threefs_proto::services::{ChunkRange, ListChunks, ReadVersions};
use threefs_storage::{ClientConfig, StorageClient, StorageConfig};

const AGE: Duration = Duration::from_micros(500);
const SECOND: u64 = 1_000_000;
/// What the clients take for the present, and when old blobs were written.
const NOW: u64 = 1_800_000_000 * SECOND;
const LONG_AGO: u64 = NOW - 100 * SECOND;

type Cache = KvCacheClient<Arc<NetworkStore<Manager>>>;

async fn start(name: &str) -> Result<Arc<Cluster>> {
    let layout = EngineConfig {
        max_chunk: 4096,
        regions: 64,
    };
    let mut c = Cluster::with_layout(name, 3, layout).await?;
    for node in 1..=3 {
        c.kill(node);
        let forgetting = StorageConfig {
            forget_after: AGE,
            ..config(&c.root, node, false)
        };
        c.start_with(forgetting).await?;
    }
    c.settle().await;
    assert_eq!(c.serving().len(), 3);
    Ok(Arc::new(c))
}

async fn forget(c: &Cluster) -> Result<()> {
    for _ in 0..3 {
        for server in c.servers.values() {
            server.forget_removed().await?;
            // Time passes below, and nothing else renews the leases.
            server.heartbeat().await?;
        }
        c.clock.pass(AGE.as_micros() as u64);
    }
    Ok(())
}

/// The version of a key that never existed.
async fn floor(c: &Cluster) -> Result<u32> {
    let request = ReadVersions {
        at: c.at(),
        flags: 0,
        ranges: vec![ChunkRange {
            chunk: ChunkId::new("never"),
            offset: 0,
            len: 1,
        }],
    };
    let reply = call(c.servers[&c.serving()[0]].addresses().0, &request).await?;
    Ok(reply.values[0].version.get())
}

/// Keys in the index of a server, with tombstones.
async fn indexed(c: &Cluster, node: u32) -> Result<usize> {
    let (mut count, mut after) = (0, None);
    loop {
        let request = ListChunks {
            at: c.at(),
            prefix: Bytes::new(),
            after,
            limit: 200,
            tombstones: true,
            reverse: false,
            peek: None,
        };
        let page = call(c.servers[&node].addresses().0, &request).await?;
        count += page.rows.len();
        after = page.next;
        if after.is_none() {
            return Ok(count);
        }
    }
}

fn client(c: &Cluster, id: u128, now: u64) -> Result<Arc<Cache>> {
    let storage = StorageClient::new(Arc::clone(&c.manager), ClientConfig::default())?;
    let store = NetworkStore::new(Arc::new(storage), Duration::from_secs(20));
    let clock: WallClock = Arc::new(move || now);
    let config = KvCacheConfig {
        clock,
        ..KvCacheConfig::new("t", Placement::new(vec![CHAIN], 1, Spread::Key)?)
    };
    KvCacheClient::new(Arc::new(store), ClientId(id), config).map(Arc::new)
}

fn key(i: usize) -> BlobKey {
    BlobKey::root(format!("{i:05}"))
}

fn index(key: &BlobKey) -> usize {
    std::str::from_utf8(&key.key).unwrap().parse().unwrap()
}

async fn write(cache: &Cache, blobs: &[usize], value: &str) -> Result<()> {
    let writes = blobs.iter().map(|&i| WriteBlob {
        overwrite: true,
        ..WriteBlob::new(key(i), value.to_owned())
    });
    let done = cache.write(&writes.collect::<Vec<_>>()).await;
    done.into_iter().try_for_each(|done| done.map(drop))
}

async fn remove(cache: &Cache, blobs: &[usize]) -> Result<()> {
    let keys: Vec<_> = blobs.iter().map(|&i| key(i)).collect();
    let done = cache.remove(&keys).await;
    done.into_iter().try_for_each(|done| done.map(drop))
}

async fn read(cache: &Cache, i: usize) -> Result<Option<Bytes>> {
    let read = ReadBlob {
        key: key(i),
        len_hint: 0,
    };
    Ok(cache.read(&[read]).await.remove(0)?.map(|blob| blob.data))
}

/// Blobs were not read since they were written. Between the listing of a page
/// and its removals, another client gets to work on the same blobs.
struct Interfere {
    cluster: Arc<Cluster>,
    other: Arc<Cache>,
}

impl AccessTimes for Interfere {
    async fn reads(&self, _: ChainId, blobs: &[Listed]) -> Result<Vec<Vec<Read>>> {
        let pick = |kind| {
            let all = blobs.iter().map(|blob| index(&blob.key));
            all.filter(|&i| kind_of(i) == kind).collect::<Vec<_>>()
        };
        let before = floor(&self.cluster).await?;
        let back = pick(Kind::Recreated);
        // Several versions per key, so that the floor rises above the others.
        for _ in 0..2 {
            write(&self.other, &back, "draft").await?;
            remove(&self.other, &back).await?;
        }
        remove(&self.other, &pick(Kind::Removed)).await?;
        // The page continues after its last key, which must not matter.
        let last = index(&blobs.last().unwrap().key);
        assert_eq!(kind_of(last), Kind::Removed);
        forget(&self.cluster).await?;
        assert!(
            floor(&self.cluster).await? > before,
            "nothing was forgotten"
        );
        write(&self.other, &back, "new").await?;
        write(&self.other, &pick(Kind::Replaced), "new").await?;
        let unread = Read { last: 0, count: 0 };
        Ok(vec![vec![unread; blobs.len()]])
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Recreated,
    Replaced,
    Untouched,
    Removed,
}

fn kind_of(i: usize) -> Kind {
    [
        Kind::Recreated,
        Kind::Replaced,
        Kind::Untouched,
        Kind::Removed,
    ][i % 4]
}

fn expire() -> CacheRules {
    CacheRules {
        max_age: Some(Duration::from_secs(50)),
        recency: Recency::Read,
        ..CacheRules::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pass_removes_only_what_it_saw_while_removals_are_forgotten() -> Result<()> {
    // Three pages, each of which ends with a key that is removed.
    const BLOBS: usize = 600;
    let c = start("gc-forget").await?;
    let all: Vec<_> = (0..BLOBS).collect();
    for some in all.chunks(50) {
        write(&*client(&c, 1, LONG_AGO)?, some, "old").await?;
    }
    let other = client(&c, 2, NOW)?;
    let times = Interfere {
        cluster: Arc::clone(&c),
        other: Arc::clone(&other),
    };
    let clock: WallClock = Arc::new(|| NOW);
    let it = CacheCollector::new(client(&c, 3, NOW)?, times, vec![CHAIN], expire(), 8, clock)?;
    let report = it.run().await;
    assert_eq!(report.failures.count, 0, "{}", report.failures);
    let quarter = BLOBS as u64 / 4;
    assert_eq!((report.expired, report.changed), (quarter, 3 * quarter));
    for i in all {
        let expected = match kind_of(i) {
            Kind::Recreated | Kind::Replaced => Some(Bytes::from("new")),
            Kind::Untouched | Kind::Removed => None,
        };
        assert_eq!(read(&other, i).await?, expected, "{i}");
    }
    forget(&c).await?;
    for node in 1..=3 {
        assert_eq!(indexed(&c, node).await?, BLOBS / 2);
    }
    Ok(())
}

/// Nobody has read anything.
struct Unread;

impl AccessTimes for Unread {
    async fn reads(&self, _: ChainId, blobs: &[Listed]) -> Result<Vec<Vec<Read>>> {
        Ok(vec![vec![Read { last: 0, count: 0 }; blobs.len()]])
    }
}

/// What a client knows about a blob that only it writes.
#[derive(Debug, Clone, PartialEq, Eq)]
enum State {
    Gone,
    /// A collector may have removed it.
    Old(Bytes),
    Young(Bytes),
}

/// What the race has covered so far. How much that is in a given number of
/// steps depends on the machine, so the clients go on until it is enough.
#[derive(Debug, Default)]
struct Covered {
    expired: AtomicU64,
    /// How often the version floor rose.
    forgotten: AtomicU64,
}

impl Covered {
    fn enough(&self) -> bool {
        self.expired.load(Ordering::SeqCst) > 20 && self.forgotten.load(Ordering::SeqCst) > 10
    }
}

async fn work(c: Arc<Cluster>, id: usize, covered: Arc<Covered>) -> Result<BTreeMap<usize, State>> {
    let (old, young) = (
        client(&c, 10 + id as u128, LONG_AGO)?,
        client(&c, 20 + id as u128, NOW)?,
    );
    let mut states = BTreeMap::new();
    let mut seed = id as u64 + 1;
    // The upper limit only matters if something is broken.
    for n in 0..4_000 {
        if n >= 400 && covered.enough() {
            break;
        }
        seed = seed.wrapping_mul(0x5851_f42d_4c95_7f2d).wrapping_add(1);
        let (i, step) = ((seed >> 40) as usize % 12 * 3 + id, seed >> 33 & 7);
        let known = states.entry(i).or_insert(State::Gone);
        let found = read(&young, i).await?;
        match known {
            State::Gone => assert_eq!(found, None, "blob {i} came back"),
            State::Young(value) => assert_eq!(found.as_ref(), Some(&*value), "blob {i}"),
            State::Old(value) => assert!(found.is_none_or(|found| found == *value)),
        }
        let value = format!("{id} {n}");
        *known = match step {
            0..3 => {
                write(&old, &[i], &value).await?;
                State::Old(value.into())
            }
            3..6 => {
                write(&young, &[i], &value).await?;
                State::Young(value.into())
            }
            _ => {
                remove(&young, &[i]).await?;
                State::Gone
            }
        };
    }
    Ok(states)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn collectors_clients_and_forgetting_race_without_losing_a_blob() -> Result<()> {
    let c = start("gc-forget-race").await?;
    let over = Arc::new(AtomicBool::new(false));
    let covered = Arc::new(Covered::default());
    let mut collectors = tokio::task::JoinSet::new();
    for id in 0..2 {
        let (client, over, covered) = (client(&c, 30 + id, NOW)?, over.clone(), covered.clone());
        collectors.spawn(async move {
            let clock: WallClock = Arc::new(|| NOW);
            let it = CacheCollector::new(client, Unread, vec![CHAIN], expire(), 8, clock)?;
            while !over.load(Ordering::SeqCst) {
                let CacheReport {
                    expired: n,
                    failures,
                    ..
                } = it.run().await;
                assert_eq!(failures.count, 0, "{failures}");
                covered.expired.fetch_add(n, Ordering::SeqCst);
            }
            Ok::<_, threefs_core::ThreeFsError>(())
        });
    }
    let (servers, done, progress) = (c.clone(), over.clone(), covered.clone());
    collectors.spawn(async move {
        let mut last = 0;
        while !done.load(Ordering::SeqCst) {
            forget(&servers).await?;
            let now = floor(&servers).await?;
            assert!(now >= last);
            let rose = u64::from(now > last);
            progress.forgotten.fetch_add(rose, Ordering::SeqCst);
            last = now;
        }
        Ok(())
    });
    let mut clients = tokio::task::JoinSet::new();
    for id in 0..3 {
        clients.spawn(work(c.clone(), id, covered.clone()));
    }
    let mut states = BTreeMap::new();
    while let Some(done) = clients.join_next().await {
        states.extend(done.unwrap()?);
    }
    over.store(true, Ordering::SeqCst);
    while let Some(done) = collectors.join_next().await {
        done.unwrap()?;
    }
    assert!(covered.enough(), "{covered:?}");
    let young = states.values().filter(|s| matches!(s, State::Young(_)));
    let clock: WallClock = Arc::new(|| NOW);
    let it = CacheCollector::new(
        client(&c, 40, NOW)?,
        Unread,
        vec![CHAIN],
        expire(),
        8,
        clock,
    )?;
    assert_eq!(it.run().await.stats.blobs, young.count() as u64);
    Ok(())
}
