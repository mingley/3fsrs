//! BlobKV schedules and the worker, also on durable replicated chains.

#[path = "../../threefs-client/tests/support/mod.rs"]
mod support;

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::Bytes;
use support::{Flaky, manual_clock, pattern, run};
use threefs_client::blobkv::{MIN_CHUNK, PutValue};
use threefs_client::kvcache::{BlobKey, WriteBlob};
use threefs_client::{
    BlobKvClient, BlobKvConfig, ChunkStore, FileStore, KvCacheClient, KvCacheConfig, Placement,
    ReplicatedStore, Spread, WallClock,
};
use threefs_core::{ChainId, ClientId, InodeId, Result, StatusCode};
use threefs_ec::{ChainSet, Config, EcStore, EcWorker, EncodingArgs, Group, Layout, MatrixKind};
use threefs_gc::{
    BlobCollector, BlobRules, CacheCollector, CacheRules, FileCollector, FileRules, GcWorker,
    Inodes, Job, NotTracked, Recency, Summary,
};
use threefs_proto::services::file_chunk_id;
use threefs_storage::LocalChain;

const HOUR: u64 = 3_600_000_000;

fn blobs<S: ChunkStore>(store: S, chain: ChainId, clock: &WallClock) -> Arc<BlobKvClient<S>> {
    let mut config = BlobKvConfig::new([7; 16], vec![chain], vec![chain]);
    config.chunk_size = MIN_CHUNK;
    config.inline_max = 100;
    config.write_grace = Duration::from_secs(60);
    config.clock = clock.clone();
    Arc::new(BlobKvClient::new(store, ClientId(1), config).unwrap())
}

fn key(i: u32) -> Bytes {
    i.to_be_bytes().to_vec().into()
}

async fn put<S: ChunkStore>(client: &BlobKvClient<S>, keys: std::ops::Range<u32>, seed: u64) {
    let values: Vec<_> = keys
        .map(|i| PutValue::new(key(i), pattern(5000, seed + u64::from(i))))
        .collect();
    for outcome in client.put(&values, true).await {
        outcome.unwrap();
    }
}

#[test]
fn blob_tables_are_compacted_and_deletions_forgotten_in_time() {
    run(async {
        let store = Flaky::default();
        let (time, clock) = manual_clock();
        let chain = ChainId(1);
        let client = blobs(store.clone(), chain, &clock);
        put(&client, 0..100, 0).await;
        time.fetch_add(1000, Ordering::Relaxed);
        put(&client, 0..80, 1000).await;
        let gone: Vec<_> = (90..100).map(key).collect();
        for outcome in client.delete(&gone).await {
            outcome.unwrap();
        }
        let rules = BlobRules {
            retention: Some(Duration::from_secs(3 * 3600)),
            ..BlobRules::default()
        };
        let all = || vec![chain];
        let it = BlobCollector::new(client.clone(), all(), all(), rules, 2).unwrap();
        assert_eq!(it.run().await.removed_chunks, 0, "within the grace period");
        time.fetch_add(HOUR, Ordering::Relaxed);
        let before = store.live();
        let report = it.run().await;
        assert_eq!((report.failures.count, report.forgotten), (0, 0));
        assert!(report.removed_chunks > 0 && report.dead_bytes >= 90 * 5000);
        assert!(store.live() < before);
        time.fetch_add(3 * HOUR, Ordering::Relaxed);
        let report = it.run().await;
        assert_eq!((report.failures.count, report.forgotten), (0, 10));
        assert_eq!(report.live_bytes, 90 * 5000);
        for i in 0..90 {
            let value = client.get(&[key(i)]).await.remove(0).unwrap().unwrap();
            let seed = if i < 80 { 1000 } else { 0 };
            assert_eq!(value.data, pattern(5000, seed + u64::from(i)));
        }
    });
}

#[test]
fn rejects_rules_that_make_no_sense() {
    let store = Flaky::default();
    let (_, clock) = manual_clock();
    let client = blobs(store, ChainId(1), &clock);
    let new = |chunks, keys, min_live, concurrency| {
        let rules = BlobRules {
            min_live,
            retention: None,
        };
        BlobCollector::new(client.clone(), chunks, keys, rules, concurrency).err()
    };
    let one = || vec![ChainId(1)];
    assert!(new(one(), one(), 0.5, 1).is_none());
    for error in [
        new(vec![], one(), 0.5, 1),
        new(one(), vec![ChainId(1), ChainId(1)], 0.5, 1),
        new(one(), one(), 1.5, 1),
        new(one(), one(), 0.5, 0),
    ] {
        assert_eq!(error.unwrap().code(), StatusCode::InvalidArgument);
    }
    assert!(GcWorker::start(Vec::new()).is_err());
}

/// Striped blobs are evicted through their keys. The erasure-coding worker then
/// frees the fragments. A blob that lost too many of them holds up nothing.
#[test]
fn striped_blobs_are_evicted_and_a_lost_one_is_passed_over() {
    let name = format!("gc-striped-{}", std::process::id());
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    let _ = std::fs::remove_dir_all(&dir);
    run(async {
        let ids = [1, 11, 12, 13].map(ChainId);
        let mut chains = Vec::new();
        for id in ids {
            let chain = LocalChain::open(&dir.join(id.get().to_string())).await;
            chains.push((id, Arc::new(chain.unwrap())));
        }
        let mut set = ChainSet::default();
        for (id, chain) in &chains {
            let peers = chain.route().peers.to_vec();
            set.insert(*id, chain.chain(), peers).unwrap();
        }
        let store = ReplicatedStore::new(chains.iter().cloned(), Duration::from_millis(50));
        let store = Arc::new(store);
        let encoding = EncodingArgs {
            matrix: MatrixKind::Cauchy,
            data_fragments: 2,
            parity_fragments: 1,
        };
        let group = Group {
            sources: vec![ids[0]],
            layout: Layout::new(encoding, ids[1..].to_vec()).unwrap(),
        };
        let config = Config {
            min_len: 1,
            cold_after: Duration::ZERO,
            orphan_after: Duration::ZERO,
            ..Config::default()
        };
        let mut coder = EcWorker::new(EcStore::new(set), vec![group], config);

        let (time, clock) = manual_clock();
        let placement = Placement::new(vec![ids[0]], 1, Spread::Key).unwrap();
        let config = KvCacheConfig {
            clock: clock.clone(),
            ..KvCacheConfig::new("t", placement)
        };
        let cache = Arc::new(KvCacheClient::new(store.clone(), ClientId(2), config).unwrap());
        let write = |i| WriteBlob::new(BlobKey::root(key(i)), pattern(100_000, i.into()));
        let writes: Vec<_> = (0..8).map(write).collect();
        assert!(cache.write(&writes).await.iter().all(Result::is_ok));
        let mut converted = 0;
        for second in 0..3 {
            let report = coder.convert(Duration::from_secs(second)).await;
            converted += report.converted;
        }
        assert_eq!(converted, 8);
        time.fetch_add(HOUR, Ordering::Relaxed);
        assert!(cache.write(&[write(9)]).await[0].is_ok());

        // Fragments sort like their blobs, so the first two belong to blob 0.
        for id in &ids[1..3] {
            let first = store.list(*id, Vec::new(), None, 1).await.unwrap();
            store.discard(*id, first[0].clone()).await.unwrap();
        }
        let rules = CacheRules {
            recency: Recency::Created,
            max_age: Some(Duration::from_secs(1800)),
            ..CacheRules::default()
        };
        let it = CacheCollector::new(cache, NotTracked, vec![ids[0]], rules, 2, clock).unwrap();
        let report = it.run().await;
        assert_eq!(
            (report.expired, report.failures.count),
            (7, 1),
            "{report:?}"
        );
        assert_eq!(report.stats.blobs, 1);
        for second in 10..13 {
            let report = coder.maintain(Duration::from_secs(second), false).await;
            assert_eq!((report.failed, report.unrecoverable), (1, 1), "{report:?}");
        }
        for (id, left) in ids.into_iter().zip([2, 0, 0, 1]) {
            let found = store.list(id, Vec::new(), None, 99).await.unwrap();
            assert_eq!(found.len(), left, "chain {id:?}");
        }
    });
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Only inode 1 exists.
struct OneInode;

impl Inodes for OneInode {
    async fn missing(&self, inodes: Vec<InodeId>) -> Result<Vec<InodeId>> {
        Ok(inodes.into_iter().filter(|id| id.get() != 1).collect())
    }
}

/// All three jobs side by side on one chain of three durable replicas.
#[test]
fn the_worker_cleans_a_replicated_chain_until_it_is_stopped() {
    let name = format!("gc-worker-{}", std::process::id());
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    let _ = std::fs::remove_dir_all(&dir);
    run(async {
        let chain = LocalChain::open(&dir).await.unwrap();
        let id = ChainId(1);
        let store = ReplicatedStore::new([(id, Arc::new(chain))], Duration::from_secs(5));
        let store = Arc::new(store);
        let (time, clock) = manual_clock();

        let placement = Placement::new(vec![id], 1, Spread::Key).unwrap();
        let config = KvCacheConfig {
            clock: clock.clone(),
            ..KvCacheConfig::new("t", placement)
        };
        let cache = KvCacheClient::new(store.clone(), ClientId(2), config).unwrap();
        let cache = Arc::new(cache);
        let write = |i| WriteBlob::new(BlobKey::root(key(i)), pattern(2 << 20, 1));
        let old: Vec<_> = (0..4).map(write).collect();
        assert!(cache.write(&old).await.iter().all(Result::is_ok));
        let blobs = blobs(store.clone(), id, &clock);
        put(&blobs, 0..60, 0).await;
        put(&blobs, 0..60, 100).await;
        for inode in [1, 2] {
            for index in 0..20 {
                let id_ = file_chunk_id(InodeId(inode), 0, index);
                let data = Bytes::from_static(b"data");
                store.write(id, id_, 0, data).await.unwrap();
            }
        }
        time.fetch_add(HOUR, Ordering::Relaxed);
        assert!(cache.write(&[write(9)]).await[0].is_ok());

        let pause = Duration::from_millis(5);
        let rules = CacheRules {
            recency: Recency::Created,
            max_age: Some(Duration::from_secs(1800)),
            ..CacheRules::default()
        };
        let all = || vec![id];
        let clocks = clock.clone();
        let cache_job = CacheCollector::new(cache.clone(), NotTracked, all(), rules, 2, clocks);
        let rules = FileRules {
            wait: Duration::ZERO,
            max_share: 0.5,
        };
        let file_job = FileCollector::new(store.clone(), OneInode, all(), rules, 2, clock);
        let blob_job = BlobCollector::new(blobs.clone(), all(), all(), BlobRules::default(), 2);
        let worker = GcWorker::start(vec![
            Job::cache("cache", pause, cache_job.unwrap()),
            Job::files("files", pause, file_job.unwrap()),
            Job::blobs("blobs", pause, blob_job.unwrap()),
        ])
        .unwrap();
        while worker.status().iter().any(|job| job.passes < 3) {
            tokio::time::sleep(pause).await;
        }
        let status = worker.status();
        worker.stop().await;
        for job in &status {
            assert_eq!(job.failed, 0, "{job:?}");
            match &job.last.as_ref().unwrap().0 {
                Summary::Cache(report) => assert_eq!(report.stats.blobs, 1),
                Summary::Files(report) => assert_eq!((report.inodes, report.missing), (1, 0)),
                Summary::Blobs(report) => assert_eq!(report.live_bytes, 60 * 5000),
            }
        }
        // One blob of three chunks, and the file.
        let count = async |prefix: &[u8]| {
            let ids = store.list(id, prefix.to_vec(), None, 256).await;
            ids.unwrap().len()
        };
        assert_eq!(count(&[0x10]).await + count(&[0x11]).await, 3);
        assert_eq!(count(&[0, 0]).await, 20);
        for i in 0..60 {
            let value = blobs.get(&[key(i)]).await.remove(0).unwrap().unwrap();
            assert_eq!(value.data, pattern(5000, 100 + u64::from(i)));
        }
    });
    std::fs::remove_dir_all(&dir).unwrap();
}
