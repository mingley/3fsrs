//! File chunks without an inode, against the real metadata service.

#[path = "../../threefs-client/tests/support/mod.rs"]
mod support;

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use support::{Flaky, Rng, chains, manual_clock, run};
use threefs_client::fs::{ChainTables, StoredFiles};
use threefs_client::{ChunkStore, FileStore, FsClient, FsConfig, OpenOptions, WallClock};
use threefs_core::{
    ChainId, ChainTableId, ChainTableVersion, ChunkId, Gid, InodeId, Result, StatusCode,
    ThreeFsError, Uid, UserInfo,
};
use threefs_gc::{FileCollector, FileReport, FileRules, Inodes};
use threefs_meta::{FixedChains, MetaStore, PartitionedKv, StoreOptions, SystemClock};
use threefs_proto::services::{Access, Layout, PathAt, RemoveKind, file_chunk_id};

const WAIT: u64 = 3_600_000_000;
const CHAIN: ChainId = ChainId(1);

fn rules(max_share: f64) -> FileRules {
    FileRules {
        wait: Duration::from_micros(WAIT),
        max_share,
    }
}

fn collector<M: Inodes>(
    store: &Flaky,
    meta: M,
    count: u32,
    max_share: f64,
    clock: &WallClock,
) -> FileCollector<Flaky, M> {
    let (store, clock) = (store.clone(), clock.clone());
    FileCollector::new(store, meta, chains(1..=count), rules(max_share), 3, clock).unwrap()
}

type Hook = Box<dyn FnOnce(&Fake) + Send>;

/// A set of inodes. Runs a hook once, before it answers.
#[derive(Clone, Default)]
struct Fake {
    live: Arc<Mutex<BTreeSet<u64>>>,
    down: Arc<AtomicUsize>,
    asked: Arc<AtomicU64>,
    hook: Arc<Mutex<Option<Hook>>>,
}

impl Fake {
    fn new(live: impl IntoIterator<Item = u64>) -> Self {
        let fake = Self::default();
        fake.live.lock().unwrap().extend(live);
        fake
    }
}

impl Inodes for Fake {
    async fn missing(&self, inodes: Vec<InodeId>) -> Result<Vec<InodeId>> {
        self.asked.fetch_add(1, Ordering::Relaxed);
        let hook = self.hook.lock().unwrap().take();
        if let Some(hook) = hook {
            hook(self);
        }
        if self.down.load(Ordering::Relaxed) > 0 {
            return Err(ThreeFsError::new(StatusCode::Unavailable, "down"));
        }
        let live = self.live.lock().unwrap();
        Ok(inodes
            .into_iter()
            .filter(|inode| !live.contains(&inode.get()))
            .collect())
    }
}

async fn chunk(store: &Flaky, chain: ChainId, inode: u64, version: u16, index: u32) {
    let id = file_chunk_id(InodeId(inode), version, index);
    let data = Bytes::from_static(b"data");
    store.write(chain, id, 0, data).await.unwrap();
}

async fn keys(store: &Flaky, chain: ChainId) -> Vec<ChunkId> {
    store.list(chain, Vec::new(), None, 100_000).await.unwrap()
}

#[test]
fn late_writes_to_a_removed_file_are_found() {
    run(async {
        let store = Flaky::default();
        let table = (ChainTableId(1), ChainTableVersion(1));
        let tables = ChainTables::default();
        tables.insert(table.0, table.1, chains(1..=5));
        let fixed = FixedChains {
            table: table.0,
            version: table.1,
            chains: 5,
        };
        let options = StoreOptions {
            removal_delay: Duration::ZERO,
            ..StoreOptions::default()
        };
        let meta = MetaStore::open(
            PartitionedKv::in_memory(4).unwrap(),
            StoredFiles::new(store.clone(), tables.clone(), 4),
            fixed,
            SystemClock,
            Layout::template(table.0, 1000, 5),
            options,
        )
        .await
        .unwrap();
        let user = UserInfo {
            uid: Uid(0),
            gid: Gid(0),
            groups: vec![],
        };
        let fs = FsClient::new(meta.clone(), store.clone(), tables, FsConfig::default());
        let create = OpenOptions::new(Access::ReadWrite).create(0o644);
        let at = |name: &str| PathAt::root(name.to_owned());
        let mut ids = Vec::new();
        for name in ["kept", "gone"] {
            let file = fs.open(&user, at(name), create.clone()).await.unwrap();
            file.write_at(0, Bytes::from(vec![7; 9000])).await.unwrap();
            ids.push(file.inode().id);
            file.close().await.unwrap();
        }
        fs.remove(&user, at("gone"), RemoveKind::File)
            .await
            .unwrap();
        let before = store.live();
        assert_eq!(meta.collect().await.unwrap().inodes, 1);
        assert_eq!(store.live(), before - 9);

        // The writes of a client that does not know about the removal.
        for (chain, index) in [(1, 0), (1, 70_000), (3, 2)] {
            chunk(&store, ChainId(chain), ids[1].get(), 0, index).await;
        }
        let (time, clock) = manual_clock();
        let it = collector(&store, meta, 5, 0.5, &clock);
        let report = it.run().await;
        let kept = report.inodes - 2;
        assert!(kept > 1, "the file spans chains");
        assert_eq!((report.missing, report.waiting), (2, 2));
        assert_eq!((report.removed_chunks, report.failures.count), (0, 0));
        time.fetch_add(WAIT - 1, Ordering::Relaxed);
        assert_eq!(it.run().await.removed_chunks, 0);
        time.fetch_add(1, Ordering::Relaxed);
        assert_eq!(it.run().await.removed_chunks, 3);
        assert_eq!(store.live(), 9);
        let clean = FileReport {
            inodes: kept,
            ..FileReport::default()
        };
        assert_eq!(it.run().await, clean);
        let file = fs
            .open(&user, at("kept"), OpenOptions::new(Access::Read))
            .await;
        let file = file.unwrap();
        assert_eq!(file.read_at(0, 9999).await.unwrap(), vec![7; 9000]);
    });
}

#[test]
fn the_wrong_metadata_removes_nothing() {
    run(async {
        let store = Flaky::default();
        for inode in 1..=100 {
            chunk(&store, CHAIN, inode, 0, 0).await;
        }
        let (time, clock) = manual_clock();
        for (live, max_share, removed) in [
            (0..=0, 0.05, 0),
            (1..=94, 0.05, 0),
            (1..=95, 0.05, 5),
            (1..=1, 1.0, 94),
        ] {
            let it = collector(&store, Fake::new(live), 1, max_share, &clock);
            assert_eq!(it.run().await.removed_chunks, 0);
            time.fetch_add(WAIT, Ordering::Relaxed);
            let report = it.run().await;
            assert_eq!(report.removed_chunks, removed);
            assert_eq!(report.refused, removed == 0);
        }
        assert_eq!(store.live(), 1);
    });
}

#[test]
fn other_keys_and_live_files_are_never_touched() {
    run(async {
        let store = Flaky::default();
        chunk(&store, CHAIN, 7, 0, 0).await;
        chunk(&store, CHAIN, 7, 3, 9).await;
        chunk(&store, CHAIN, 9, 0, 0).await;
        let dead = file_chunk_id(InodeId(9), 0, 0);
        let mut others = vec![
            ChunkId::new(b"\x10t:key"),
            ChunkId::new(b"\x20key"),
            ChunkId::new(b"\x00"),
            ChunkId::new(b"\x00\x00"),
            ChunkId::new(&dead.as_bytes()[..15]),
        ];
        // A fragment of source chain 5, whose name starts like a file's.
        others.push(ChunkId::new([dead.as_bytes(), &[0, 0, 5]].concat()));
        for id in &others {
            let data = Bytes::from_static(b"x");
            store.write(CHAIN, id.clone(), 0, data).await.unwrap();
        }
        let (time, clock) = manual_clock();
        let it = collector(&store, Fake::new([7]), 1, 0.5, &clock);
        it.run().await;
        time.fetch_add(WAIT, Ordering::Relaxed);
        assert_eq!(it.run().await.removed_chunks, 1);
        let mut expected = others;
        expected.push(file_chunk_id(InodeId(7), 0, 0));
        expected.push(file_chunk_id(InodeId(7), 3, 9));
        expected.sort();
        assert_eq!(keys(&store, CHAIN).await, expected);
    });
}

#[test]
fn large_files_are_skipped_and_what_follows_is_not() {
    run(async {
        let store = Flaky::default();
        for index in 0..5000 {
            chunk(&store, CHAIN, 5, 0, index).await;
            chunk(&store, CHAIN, 6, 0, index).await;
        }
        for inode in 7..800 {
            chunk(&store, CHAIN, inode, 0, 0).await;
        }
        let fake = Fake::new((5..800).filter(|inode| inode % 100 != 6));
        let (time, clock) = manual_clock();
        let it = collector(&store, fake.clone(), 1, 0.5, &clock);
        let report = it.run().await;
        assert_eq!((report.inodes, report.missing), (795, 8));
        assert!(fake.asked.load(Ordering::Relaxed) <= 7);
        time.fetch_add(WAIT, Ordering::Relaxed);
        assert_eq!(it.run().await.removed_chunks, 5007);
        assert_eq!(store.live(), 5000 + 793 - 7);
    });
}

#[test]
fn nothing_is_removed_while_the_metadata_cannot_answer_or_changes_its_mind() {
    run(async {
        let store = Flaky::default();
        for inode in 1..=4 {
            chunk(&store, CHAIN, inode, 0, 0).await;
        }
        let (time, clock) = manual_clock();
        let fake = Fake::new(1..=3);
        let it = collector(&store, fake.clone(), 1, 0.5, &clock);
        it.run().await;
        time.fetch_add(WAIT, Ordering::Relaxed);
        fake.down.store(1, Ordering::Relaxed);
        let report = it.run().await;
        assert_eq!((report.removed_chunks, report.failures.count), (0, 1));
        fake.down.store(0, Ordering::Relaxed);

        // It appears between the survey and the removal.
        let again = fake.hook.clone();
        *fake.hook.lock().unwrap() = Some(Box::new(move |_| {
            *again.lock().unwrap() = Some(Box::new(|fake| {
                fake.live.lock().unwrap().insert(4);
            }));
        }));
        let report = it.run().await;
        assert_eq!((report.missing, report.removed_chunks), (1, 0));
        assert_eq!(report.failures.count, 1);
        assert_eq!(store.live(), 4);

        // An absence that ended starts over.
        it.run().await;
        fake.live.lock().unwrap().remove(&4);
        assert_eq!(it.run().await.waiting, 1);
    });
}

/// Files come and go, with stray chunks, while two collectors run on a store
/// that loses replies. Live chunks stay, and in the end nothing else does.
#[test]
fn racing_collectors_remove_exactly_the_orphans() {
    static REMOVED: AtomicU64 = AtomicU64::new(0);
    for seed in 0..150 {
        run(async {
            let store = Flaky::seeded(seed, 100);
            let (time, clock) = manual_clock();
            let fake = Fake::default();
            let mut tasks = tokio::task::JoinSet::new();
            for _ in 0..2 {
                let it = collector(&store, fake.clone(), 3, 1.0, &clock);
                let time = time.clone();
                tasks.spawn(async move {
                    for _ in 0..12 {
                        time.fetch_add(WAIT / 2, Ordering::Relaxed);
                        let removed = it.run().await.removed_chunks;
                        REMOVED.fetch_add(removed, Ordering::Relaxed);
                    }
                });
            }
            for id in 0..3_u64 {
                let (store, fake) = (store.clone(), fake.clone());
                tasks.spawn(async move {
                    let mut rng = Rng(seed << 8 | id);
                    for serial in 0..10 {
                        let inode = serial * 3 + id + 1;
                        fake.live.lock().unwrap().insert(inode);
                        let chain = ChainId(rng.below(3) as u32 + 1);
                        let mut stored = Vec::new();
                        for index in 0..rng.below(4) as u32 {
                            let key = file_chunk_id(InodeId(inode), 0, index);
                            let data = Bytes::from_static(b"data");
                            if store.write(chain, key.clone(), 0, data).await.is_ok() {
                                stored.push(key);
                            }
                        }
                        let found = keys(&store, chain).await;
                        for key in stored {
                            assert!(found.contains(&key), "seed {seed}: lost a live chunk");
                        }
                        if rng.below(2) == 0 {
                            fake.live.lock().unwrap().remove(&inode);
                            // A straggler.
                            let key = file_chunk_id(InodeId(inode), 0, 9);
                            let data = Bytes::from_static(b"late");
                            let _ = store.write(chain, key, 0, data).await;
                        }
                    }
                });
            }
            while let Some(done) = tasks.join_next().await {
                done.unwrap();
            }
            store.heal();
            let it = collector(&store, fake.clone(), 3, 1.0, &clock);
            it.run().await;
            time.fetch_add(WAIT, Ordering::Relaxed);
            assert_eq!(it.run().await.failures.count, 0);
            let live = fake.live.lock().unwrap().clone();
            for chain in chains(1..=3) {
                for key in keys(&store, chain).await {
                    let (inode, ..) = threefs_proto::services::parse_file_chunk_id(&key).unwrap();
                    assert!(live.contains(&inode.get()), "seed {seed}");
                }
            }
        });
    }
    assert!(REMOVED.load(Ordering::Relaxed) > 100);
}
