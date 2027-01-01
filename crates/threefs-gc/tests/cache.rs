//! Eviction of cached blobs, with reads on any replica, races and faults.

#[path = "../../threefs-client/tests/support/mod.rs"]
mod support;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use support::{Flaky, Rng, chains, immediately, manual_clock, pattern, run};
use threefs_client::kvcache::{BlobKey, Listed, WriteBlob, Written};
use threefs_client::{
    ChunkStore, Decision, KvCacheClient, KvCacheConfig, Placement, Spread, WallClock,
};
use threefs_core::{ChainId, ClientId, NodeId, Result, StatusCode, ThreeFsError};
use threefs_gc::{
    AccessTimes, CacheCollector, CacheReport, CacheRules, NotTracked, Read, Recency, last_uses,
};
use threefs_storage::ReadRange;

const SECOND: u64 = 1_000_000;
const CHAINS: std::ops::RangeInclusive<u32> = 1..=5;
const REPLICAS: [NodeId; 3] = [NodeId(1), NodeId(2), NodeId(3)];

type Hook = Box<dyn FnOnce() + Send>;

#[derive(Default)]
struct Replica {
    horizon: u64,
    down: bool,
    reads: BTreeMap<Bytes, Read>,
}

/// Three replicas that remember reads, each on its own.
#[derive(Clone, Default)]
struct Times(
    Arc<Mutex<BTreeMap<NodeId, Replica>>>,
    Arc<Mutex<Option<Hook>>>,
);

impl Times {
    fn new(horizon: u64) -> Self {
        let times = Self::default();
        for node in REPLICAS {
            let replica = Replica {
                horizon,
                ..Replica::default()
            };
            times.0.lock().unwrap().insert(node, replica);
        }
        times
    }

    fn edit(&self, node: NodeId, edit: impl FnOnce(&mut Replica)) {
        edit(self.0.lock().unwrap().get_mut(&node).unwrap());
    }

    fn read(&self, node: NodeId, key: &Bytes, at: u64) {
        self.edit(node, |replica| {
            let read = replica
                .reads
                .entry(key.clone())
                .or_insert(Read { last: 0, count: 0 });
            read.last = at;
            read.count += 1;
        });
    }
}

impl AccessTimes for Times {
    async fn reads(&self, _chain: ChainId, blobs: &[Listed]) -> Result<Vec<Vec<Read>>> {
        let mut answers = Vec::new();
        for replica in self.0.lock().unwrap().values() {
            if replica.down {
                return Err(ThreeFsError::new(StatusCode::Unavailable, "replica down"));
            }
            let unknown = Read {
                last: replica.horizon,
                count: 0,
            };
            let read = |blob: &Listed| *replica.reads.get(&blob.key.key).unwrap_or(&unknown);
            answers.push(blobs.iter().map(read).collect());
        }
        if let Some(hook) = self.1.lock().unwrap().take() {
            hook();
        }
        Ok(answers)
    }
}

fn client(store: &Flaky, id: u128, clock: &WallClock) -> Arc<KvCacheClient<Flaky>> {
    let placement = Placement::new(chains(CHAINS), 3, Spread::Key).unwrap();
    let config = KvCacheConfig {
        clock: clock.clone(),
        orphan_grace: Duration::from_secs(60),
        ..KvCacheConfig::new("t", placement)
    };
    Arc::new(KvCacheClient::new(store.clone(), ClientId(id), config).unwrap())
}

fn name(i: u64) -> Bytes {
    format!("{i:05}").into_bytes().into()
}

async fn put(client: &KvCacheClient<Flaky>, i: u64, len: usize) {
    let mut write = WriteBlob::new(BlobKey::root(name(i)), pattern(len, i));
    write.overwrite = true;
    let outcome = client.write(&[write]).await.remove(0).unwrap();
    assert!(matches!(outcome, Written::Stored(_)));
}

async fn present(client: &KvCacheClient<Flaky>, count: u64) -> BTreeSet<u64> {
    let keys: Vec<_> = (0..count).map(|i| BlobKey::root(name(i))).collect();
    let found = client.stat(&keys).await;
    (0..count)
        .zip(found)
        .filter(|(_, found)| found.as_ref().unwrap().is_some())
        .map(|(i, _)| i)
        .collect()
}

struct Setup {
    store: Flaky,
    time: Arc<AtomicU64>,
    clock: WallClock,
    client: Arc<KvCacheClient<Flaky>>,
    times: Times,
}

impl Setup {
    fn new() -> Self {
        let store = Flaky::default();
        let (time, clock) = manual_clock();
        Self {
            client: client(&store, 1, &clock),
            times: Times::new(clock()),
            store,
            time,
            clock,
        }
    }

    fn advance(&self, seconds: u64) -> u64 {
        self.time.fetch_add(seconds * SECOND, Ordering::Relaxed) + seconds * SECOND
    }

    async fn collect(&self, rules: CacheRules) -> CacheReport {
        let (times, clock) = (self.times.clone(), self.clock.clone());
        CacheCollector::new(self.client.clone(), times, chains(CHAINS), rules, 4, clock)
            .unwrap()
            .run()
            .await
    }
}

fn idle(seconds: u64) -> CacheRules {
    CacheRules {
        max_idle: Some(Duration::from_secs(seconds)),
        ..CacheRules::default()
    }
}

#[test]
fn a_read_on_any_replica_keeps_a_blob() {
    run(async {
        let it = Setup::new();
        for i in 0..12 {
            put(&it.client, i, 100).await;
        }
        let now = it.advance(90);
        for (i, node) in (0..3).zip(REPLICAS) {
            it.times.read(node, &name(i), now);
        }
        it.advance(20);
        let report = it.collect(idle(100)).await;
        assert_eq!(report.failures.count, 0);
        assert_eq!((report.expired, report.removed_bytes), (9, 900));
        assert_eq!(present(&it.client, 12).await, BTreeSet::from([0, 1, 2]));
        assert_eq!((report.stats.blobs, report.stats.bytes), (3, 300));
        assert_eq!(report.stats.oldest, Some(now));
        assert_eq!(report.stats.reuse.count(), 3);
        let reuse = report.stats.reuse.quantile(0.5).unwrap();
        assert!((90 * SECOND..102 * SECOND).contains(&reuse), "{reuse}");
        it.advance(79);
        assert_eq!(it.collect(idle(100)).await.expired, 0);
        it.advance(1);
        assert_eq!(it.collect(idle(100)).await.expired, 3);
        assert_eq!(it.store.live(), 0);
    });
}

#[test]
fn measuring_removes_nothing() {
    run(async {
        let it = Setup::new();
        for i in 0..12 {
            put(&it.client, i, 100).await;
        }
        // Two blobs with parts of their own, one of them without its head.
        put(&it.client, 12, 5_000_000).await;
        put(&it.client, 13, 5_000_000).await;
        let chain = ChainId(1);
        let mut orphaned = false;
        for chain in chains(CHAINS) {
            for blob in it.client.list(chain, None, 100).await.unwrap().items {
                if blob.key.key == name(13) {
                    let head = ReadRange {
                        id: blob.head().clone(),
                        offset: 0,
                        len: 1,
                    };
                    let found = it.store.read(chain, vec![head]).await.unwrap().remove(0);
                    let version = found.unwrap().version;
                    let removed = it.store.remove(chain, blob.head().clone(), version).await;
                    assert!(matches!(removed, Ok(Decision::Applied(_))));
                    orphaned = true;
                }
            }
        }
        assert!(orphaned);
        let now = it.advance(1_000);
        it.times.read(REPLICAS[1], &name(3), now);
        it.times.read(REPLICAS[2], &name(3), now - SECOND);
        let live = it.store.live();
        // Every one of these rules would empty the table.
        let rules = CacheRules {
            max_age: Some(Duration::from_secs(1)),
            max_idle: Some(Duration::from_secs(1)),
            max_bytes: Some(0),
            hottest: 1,
            ..CacheRules::default()
        };
        let collector = |times| {
            let (client, clock) = (it.client.clone(), it.clock.clone());
            CacheCollector::new(client, times, chains(CHAINS), rules, 4, clock).unwrap()
        };
        let (stats, failures) = collector(it.times.clone()).measure().await;
        assert_eq!(failures.count, 0, "{failures}");
        assert_eq!((stats.blobs, stats.bytes), (13, 1_200 + 5_000_000));
        assert_eq!((stats.newest, stats.reuse.count()), (Some(now), 1));
        assert_eq!(
            (&stats.hottest[0].root, stats.hottest[0].reads),
            (&name(3), 2)
        );
        assert_eq!(it.store.live(), live);

        let page = it.client.list(chain, None, 100).await.unwrap().items;
        let uses = last_uses(&it.times, chain, &page).await.unwrap();
        for (blob, used) in page.iter().zip(&uses) {
            let read = blob.key.key == name(3);
            assert_eq!(
                (used.reads, used.observed),
                (if read { 2 } else { 0 }, read)
            );
        }
        it.times.edit(REPLICAS[0], |replica| replica.down = true);
        assert!(last_uses(&it.times, chain, &page).await.is_err());
        let (_, failures) = collector(it.times.clone()).measure().await;
        assert!(failures.count > 0);
        it.times.edit(REPLICAS[0], |replica| replica.down = false);

        // The same rules do remove all that, including the abandoned parts.
        let report = it.collect(rules).await;
        assert_eq!((report.expired, report.failures.count), (13, 0));
        assert!(report.parts > 0);
        assert_eq!(it.store.live(), 0);
    });
}

#[test]
fn a_silent_or_restarted_replica_delays_eviction() {
    run(async {
        let it = Setup::new();
        for i in 0..20 {
            put(&it.client, i, 10).await;
        }
        let restart = it.advance(1000);
        it.times.edit(REPLICAS[2], |replica| replica.down = true);
        let rules = CacheRules {
            max_bytes: Some(1),
            ..idle(100)
        };
        let report = it.collect(rules).await;
        assert_eq!((report.expired, report.evicted), (0, 0));
        assert!(report.failures.count > 0);
        let (_, error) = report.failures.first.unwrap();
        assert_eq!(error.code(), StatusCode::Unavailable);

        it.times.edit(REPLICAS[2], |replica| {
            replica.down = false;
            replica.horizon = restart;
        });
        it.advance(99);
        let report = it.collect(idle(100)).await;
        assert_eq!((report.expired, report.failures.count), (0, 0));
        assert_eq!(report.stats.reuse.count(), 0, "a restart is not a read");
        it.advance(1);
        assert_eq!(it.collect(idle(100)).await.expired, 20);
    });
}

#[test]
fn the_byte_limit_removes_the_least_recently_used_of_the_whole_table() {
    run(async {
        let it = Setup::new();
        const COUNT: u64 = 700;
        for i in 0..COUNT {
            put(&it.client, i, 1000).await;
        }
        // Ages double every ten blobs, so that no two groups share a bucket.
        let now = it.advance(1 << 21);
        for i in 0..COUNT {
            let age = SECOND << (i / 50);
            it.times.read(REPLICAS[i as usize % 3], &name(i), now - age);
        }
        for keep in [650, 333, 50] {
            let rules = CacheRules {
                max_bytes: Some(keep * 1000),
                hottest: 3,
                ..CacheRules::default()
            };
            let report = it.collect(rules).await;
            assert_eq!(report.failures.count, 0);
            assert_eq!(report.stats.blobs, keep, "as many as fit");
            assert_eq!(report.stats.hottest.len(), 3);
            let kept = present(&it.client, COUNT).await;
            assert_eq!(kept.len() as u64, keep);
            let oldest = kept.last().unwrap() / 50;
            for i in (0..COUNT).filter(|i| !kept.contains(i)) {
                assert!(i / 50 >= oldest, "{i} went before {oldest}");
            }
        }
    });
}

#[test]
fn creation_order_works_without_read_times() {
    run(async {
        let it = Setup::new();
        for i in 0..30 {
            put(&it.client, i, 1000).await;
            it.advance(1 << (i / 2));
        }
        let collector = |rules| {
            let (client, clock) = (it.client.clone(), it.clock.clone());
            CacheCollector::new(client, NotTracked, chains(CHAINS), rules, 4, clock).unwrap()
        };
        let rules = CacheRules {
            max_bytes: Some(10_000),
            ..CacheRules::default()
        };
        let report = collector(rules).run().await;
        let (_, error) = report.failures.first.unwrap();
        assert_eq!(error.code(), StatusCode::Unimplemented);
        assert_eq!(it.store.live(), 30);

        let rules = CacheRules {
            recency: Recency::Created,
            ..rules
        };
        let report = collector(rules).run().await;
        assert_eq!((report.evicted, report.failures.count), (20, 0));
        assert_eq!(present(&it.client, 30).await, (20..30).collect());

        let rules = CacheRules {
            max_bytes: None,
            max_age: Some(Duration::from_secs((1 << 15) + 1)),
            ..rules
        };
        assert_eq!(collector(rules).run().await.expired, 8);
        assert_eq!(present(&it.client, 30).await, BTreeSet::from([28, 29]));
    });
}

#[test]
fn age_counts_whatever_the_reads() {
    run(async {
        let it = Setup::new();
        put(&it.client, 0, 10).await;
        let now = it.advance(100);
        put(&it.client, 1, 10).await;
        it.times.read(REPLICAS[0], &name(0), now);
        let rules = CacheRules {
            max_age: Some(Duration::from_secs(100)),
            ..CacheRules::default()
        };
        assert_eq!(it.collect(rules).await.expired, 1);
        assert_eq!(present(&it.client, 2).await, BTreeSet::from([1]));
    });
}

#[test]
fn a_blob_replaced_during_the_decision_stays() {
    run(async {
        let it = Setup::new();
        put(&it.client, 0, 3 << 20).await;
        it.advance(1000);
        let writer = client(&it.store, 2, &it.clock);
        let race = Box::new(move || immediately(put(&writer, 0, 2 << 20)));
        *it.times.1.lock().unwrap() = Some(race);
        // Other chains ask too. Leave only the one with the blob.
        let report = it.collect(idle(100)).await;
        assert_eq!((report.expired, report.changed), (0, 1));
        let blob = it.client.stat(&[BlobKey::root(name(0))]).await.remove(0);
        assert_eq!(blob.unwrap().unwrap().len, 2 << 20);
        assert_eq!(it.collect(idle(100)).await.stats.blobs, 1);
    });
}

#[test]
fn a_damaged_blob_does_not_stop_the_rest() {
    run(async {
        let it = Setup::new();
        for i in 0..40 {
            put(&it.client, i, 10).await;
        }
        let page = it.client.list(ChainId(1), None, 9).await.unwrap();
        *it.store.0.damaged.lock().unwrap() = Some(page.items[0].head().clone());
        it.advance(1000);
        let report = it.collect(idle(100)).await;
        assert_eq!((report.expired, report.failures.count), (39, 1));
        assert_eq!(it.store.live(), 1);
    });
}

type Use = (u64, u64);
const IDLE: u64 = 40;

/// What the clients did, and which removals that permits.
#[derive(Default)]
struct Record {
    /// Start and end of each use since the blob was written.
    uses: BTreeMap<u64, Vec<Use>>,
    /// Passes that asked for the read times of a blob while it was idle for
    /// long enough. Only they may remove it, even if it was used since.
    may_remove: BTreeSet<(u64, u64)>,
    ended: BTreeSet<u64>,
}

/// The read times as one pass sees them.
struct Pass {
    id: u64,
    times: Times,
    record: Arc<Mutex<Record>>,
    clock: WallClock,
}

impl AccessTimes for Pass {
    async fn reads(&self, chain: ChainId, blobs: &[Listed]) -> Result<Vec<Vec<Read>>> {
        // Before the answer, which can then only know of more uses.
        {
            let now = (self.clock)();
            let record = &mut *self.record.lock().unwrap();
            for blob in blobs {
                let i = std::str::from_utf8(&blob.key.key).unwrap().parse().unwrap();
                let last = record.uses.get(&i).and_then(|uses| uses.last());
                // The outcome of its write may be unknown.
                if last.is_none_or(|(start, _)| now - start >= IDLE * SECOND) {
                    record.may_remove.insert((self.id, i));
                }
            }
        }
        self.times.reads(chain, blobs).await
    }
}

/// Readers, writers and two collectors race on a store that loses replies. No
/// blob goes before its time, and afterwards the table fits its limit.
#[test]
fn racing_collectors_never_evict_early_or_leak() {
    static EVICTED: AtomicU64 = AtomicU64::new(0);
    const NAMES: u64 = 24;
    let race = |seed: u64| {
        run(async {
            let store = Flaky::seeded(seed, 60);
            let (time, clock) = manual_clock();
            let times = Times::new(clock());
            let record: Arc<Mutex<Record>> = Arc::default();
            let mut tasks = tokio::task::JoinSet::new();
            for id in 0..2_u64 {
                let rules = idle(IDLE);
                let client = client(&store, u128::from(id) + 10, &clock);
                let (times, clock) = (times.clone(), clock.clone());
                let record = record.clone();
                tasks.spawn(async move {
                    // Enough passes to last as long as the clients below.
                    for n in 0..24 {
                        let (client, clock) = (client.clone(), clock.clone());
                        let times = Pass {
                            id: n * 2 + id,
                            times: times.clone(),
                            record: record.clone(),
                            clock: clock.clone(),
                        };
                        let all = chains(CHAINS);
                        let it = CacheCollector::new(client, times, all, rules, 3, clock).unwrap();
                        let report = it.run().await;
                        record.lock().unwrap().ended.insert(n * 2 + id);
                        EVICTED.fetch_add(report.expired, Ordering::Relaxed);
                    }
                });
            }
            for id in 0..3_u64 {
                let client = client(&store, u128::from(id) + 1, &clock);
                let (times, record, time) = (times.clone(), record.clone(), time.clone());
                tasks.spawn(async move {
                    let mut rng = Rng(seed << 8 | id);
                    for _ in 0..60 {
                        time.fetch_add(rng.below(2 * SECOND), Ordering::Relaxed);
                        // Each task owns its names, so it knows their state.
                        let i = rng.below(NAMES / 3) * 3 + id;
                        let key = BlobKey::root(name(i));
                        let before = time.load(Ordering::Relaxed);
                        let ended = record.lock().unwrap().ended.clone();
                        let Ok(found) = client.stat(std::slice::from_ref(&key)).await.remove(0)
                        else {
                            continue;
                        };
                        let now = time.load(Ordering::Relaxed);
                        if found.is_some() {
                            times.read(REPLICAS[rng.below(3) as usize], &key.key, now);
                            let record = &mut *record.lock().unwrap();
                            record.uses.entry(i).or_default().push((before, now));
                            // It outlived these passes.
                            let over = |&(pass, j): &(u64, u64)| j == i && ended.contains(&pass);
                            record.may_remove.retain(|mark| !over(mark));
                            continue;
                        }
                        {
                            let record = &mut *record.lock().unwrap();
                            let uses = record.uses.remove(&i).unwrap_or_default();
                            let expected = record.may_remove.iter().any(|(_, j)| *j == i);
                            assert!(
                                uses.is_empty() || expected,
                                "seed {seed} blob {i}: {uses:?}"
                            );
                            record.may_remove.retain(|(_, j)| *j != i);
                        }
                        let len = [50, (1 << 20) + 5][rng.below(2) as usize];
                        let write = WriteBlob::new(key, pattern(len, i));
                        if client.write(&[write]).await[0].is_ok() {
                            let end = time.load(Ordering::Relaxed);
                            record.lock().unwrap().uses.insert(i, vec![(now, end)]);
                        }
                    }
                });
            }
            while let Some(done) = tasks.join_next().await {
                done.unwrap();
            }
            store.heal();
            time.fetch_add(61 * SECOND, Ordering::Relaxed);
            let client = client(&store, 99, &clock);
            let rules = CacheRules {
                max_bytes: Some(3 << 20),
                ..CacheRules::default()
            };
            let all = chains(CHAINS);
            let it = CacheCollector::new(client.clone(), times, all, rules, 3, clock).unwrap();
            let report = it.run().await;
            assert_eq!(report.failures.count, 0);
            assert!(report.stats.bytes <= 3 << 20);
            let keys: Vec<_> = (0..NAMES).map(|i| BlobKey::root(name(i))).collect();
            let expected: usize = client
                .stat(&keys)
                .await
                .into_iter()
                .filter_map(|blob| blob.unwrap())
                .map(|blob| if blob.len > 1 << 20 { 2 } else { 1 })
                .sum();
            assert_eq!(store.live(), expected, "seed {seed}");
        });
    };
    std::thread::scope(|scope| {
        for lane in 0..4 {
            scope.spawn(move || (lane..80).step_by(4).for_each(race));
        }
    });
    assert!(EVICTED.load(Ordering::Relaxed) > 100);
}
