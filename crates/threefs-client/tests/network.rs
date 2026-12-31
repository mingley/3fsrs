//! Clients and chains with a network in between: updates that arrive late or
//! more than once, and storage servers that fail during the work.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use threefs_client::fs::{ChainTables, StoredFiles};
use threefs_client::kvcache::{BlobKey, ReadBlob, WriteBlob};
use threefs_client::{
    ChainStore, ChunkStore, Coordinators, Decision, Expect, Failed, FileStore, FsClient, FsConfig,
    KvCacheClient, KvCacheConfig, MemoryStore, NetworkStore, OpenOptions, Placement, Spread,
    StripeLayouts,
};
use threefs_core::{
    ChainId, ChainTableId, ChainTableVersion, ChunkId, ChunkVer, ClientId, Gid, NodeId, Result,
    StatusCode, ThreeFsError, Uid, UserInfo,
};
use threefs_meta::{FixedChains, LogOptions, MetaStore, PartitionedKv, StoreOptions, SystemClock};
use threefs_proto::services::{Access, ChainSpace, Layout, PathAt};
use threefs_storage::{
    ClientConfig, Content, EntryState, Guard, ListEntry, ListPage, ListQuery, Mutation, ReadRange,
    StorageClient, Versioned as Stored,
};

#[path = "../../threefs-storage/tests/cluster/mod.rs"]
mod cluster;
mod support;
use cluster::{CHAIN, Cluster, Manager};
use support::Rng;

fn pattern(len: usize, seed: u64) -> Bytes {
    let mut rng = Rng(seed);
    (0..len).map(|_| rng.next() as u8).collect()
}

fn lost() -> ThreeFsError {
    ThreeFsError::new(StatusCode::TimedOut, "no reply")
}

type Key = (ChainId, ChunkId);
type Update = (Key, Guard, Mutation);

/// Chains in memory behind a bad network. A call that times out may have
/// applied, may never apply, or may apply at any later time, even twice.
struct Late {
    rng: Mutex<Rng>,
    /// Per mille.
    lose: u64,
    values: Mutex<BTreeMap<Key, (u32, Content)>>,
    travelling: Mutex<Vec<Update>>,
    /// Late arrivals that found their guard broken.
    refused: Mutex<usize>,
    /// No call to this chain gets an answer.
    dead: Mutex<Option<ChainId>>,
}

impl Late {
    fn new(seed: u64, lose: u64) -> Self {
        Self {
            rng: Mutex::new(Rng(seed)),
            lose,
            values: Mutex::default(),
            travelling: Mutex::default(),
            refused: Mutex::default(),
            dead: Mutex::default(),
        }
    }

    fn dice(&self, n: u64) -> u64 {
        self.rng.lock().unwrap().below(n)
    }

    fn apply(&self, (id, guard, op): Update) -> Result<ChunkVer> {
        let mut values = self.values.lock().unwrap();
        let (version, data) = values.get(&id).cloned().unwrap_or((0, Content::Absent));
        assert!(matches!(guard, Guard::Version(_)), "unguarded update");
        if guard != Guard::Version(ChunkVer(version)) {
            return Err(ThreeFsError::new(StatusCode::PreconditionFailed, "guard"));
        }
        let bytes = || match &data {
            Content::Data(data) => Ok(data.to_vec()),
            Content::Absent => Ok(Vec::new()),
            Content::Sealed(_) => Err(ThreeFsError::new(StatusCode::InvalidArgument, "sealed")),
        };
        let next = match op {
            Mutation::Put(data) => Content::Data(data),
            Mutation::Seal(descriptor) => Content::Sealed(descriptor),
            Mutation::Remove => Content::Absent,
            Mutation::Write { offset, data: part } => {
                let mut data = bytes()?;
                let offset = offset as usize;
                data.resize(data.len().max(offset + part.len()), 0);
                data[offset..offset + part.len()].copy_from_slice(&part);
                Content::Data(data.into())
            }
            Mutation::Resize(len) => {
                let mut data = bytes()?;
                data.resize(len as usize, 0);
                Content::Data(data.into())
            }
            other => panic!("unexpected {other:?}"),
        };
        values.insert(id, (version + 1, next));
        Ok(ChunkVer(version + 1))
    }

    /// Something from earlier may arrive before each call.
    fn arrive(&self) {
        let mut travelling = self.travelling.lock().unwrap();
        while !travelling.is_empty() && self.dice(3) == 0 {
            let index = self.dice(travelling.len() as u64) as usize;
            let update = travelling[index].clone();
            if self.dice(3) != 0 {
                travelling.swap_remove(index);
            }
            if self.apply(update).is_err() {
                *self.refused.lock().unwrap() += 1;
            }
        }
    }
}

impl Coordinators for Late {
    const DELAYED: bool = true;

    fn available(&self, _: ChainId) -> bool {
        true
    }

    fn choices(&self, _: ChainId) -> Result<usize> {
        Ok(1)
    }

    async fn space(&self, _: ChainId) -> Result<ChainSpace> {
        Err(ThreeFsError::unimplemented("free space of this simulation"))
    }

    async fn read(&self, chain: ChainId, _: usize, ranges: &[ReadRange]) -> Result<Vec<Stored>> {
        tokio::task::yield_now().await;
        self.arrive();
        if self.dice(1000) < self.lose || *self.dead.lock().unwrap() == Some(chain) {
            return Err(lost());
        }
        let values = self.values.lock().unwrap();
        let find = |range: &ReadRange| {
            let found = values.get(&(chain, range.id.clone())).cloned();
            let (version, content) = found.unwrap_or((0, Content::Absent));
            let content = match content {
                Content::Data(data) => {
                    let start = data.len().min(range.offset as usize);
                    let end = data.len().min(start + range.len as usize);
                    Content::Data(data.slice(start..end))
                }
                other => other,
            };
            Stored {
                version: ChunkVer(version),
                content,
            }
        };
        Ok(ranges.iter().map(find).collect())
    }

    async fn list(&self, chain: ChainId, _: usize, query: &ListQuery) -> Result<ListPage> {
        self.arrive();
        let values = self.values.lock().unwrap();
        let here = values.iter().filter(|((at, _), _)| *at == chain);
        let rows = here.filter_map(|((_, id), (version, content))| {
            let mut unverified = Bytes::new();
            let state = match content {
                Content::Data(data) => {
                    let most = query.peek.unwrap_or(0) as usize;
                    unverified = data.slice(..data.len().min(most));
                    EntryState::Live(data.len() as u32)
                }
                Content::Sealed(descriptor) => EntryState::Sealed(descriptor.clone()),
                Content::Absent => return None,
            };
            Some(ListEntry {
                id: id.clone(),
                version: ChunkVer(*version),
                state,
                unverified,
            })
        });
        assert!(!query.reverse, "not needed here");
        let entries: Vec<_> = rows
            .filter(|row| row.id.as_bytes().starts_with(&query.prefix))
            .filter(|row| query.after.as_ref().is_none_or(|after| row.id > *after))
            .take(query.limit.into())
            .collect();
        let full = entries.len() == usize::from(query.limit);
        let next = entries.last().filter(|_| full).map(|row| row.id.clone());
        Ok(ListPage { entries, next })
    }

    async fn update(
        &self,
        chain: ChainId,
        id: &ChunkId,
        guard: Guard,
        op: Mutation,
    ) -> std::result::Result<ChunkVer, Failed> {
        tokio::task::yield_now().await;
        self.arrive();
        let unknown = |error| Failed {
            error,
            harmless: false,
        };
        if *self.dead.lock().unwrap() == Some(chain) {
            return Err(unknown(lost()));
        }
        let update = ((chain, id.clone()), guard, op);
        if self.dice(1000) >= self.lose {
            return self.apply(update).map_err(unknown);
        }
        match self.dice(3) {
            0 => drop(self.apply(update)),
            1 => self.travelling.lock().unwrap().push(update),
            _ => {
                let _ = self.apply(update.clone());
                self.travelling.lock().unwrap().push(update);
            }
        }
        Err(unknown(lost()))
    }
}

fn layout() -> threefs_ec::Layout {
    let encoding = threefs_ec::EncodingArgs {
        matrix: threefs_ec::MatrixKind::Cauchy,
        data_fragments: 2,
        parity_fragments: 1,
    };
    threefs_ec::Layout::new(encoding, [11, 12, 13].map(ChainId).to_vec()).unwrap()
}

async fn get(store: &impl ChunkStore, id: &ChunkId) -> Option<threefs_client::Versioned> {
    let range = ReadRange {
        id: id.clone(),
        offset: 0,
        len: 1 << 19,
    };
    store.read(CHAIN, vec![range]).await.unwrap().remove(0)
}

/// Once a call has returned, no copy of it changes anything, so one caller
/// sees exactly what it did. Full chunks go to stripes, also while one chain of
/// fragments does not answer.
#[tokio::test(start_paused = true)]
async fn delayed_copies_of_an_update_never_apply_later() {
    let (mut refused, mut stripes) = (0, [0, 0]);
    for seed in 0..60 {
        let layouts = StripeLayouts::default();
        layouts.set([(CHAIN, Arc::new(layout()))]);
        let store = ChainStore::over(Late::new(seed, 300), Duration::from_secs(600));
        let store = store.with_stripes(layouts);
        let memory = MemoryStore::default();
        let mut rng = Rng(seed ^ 77);
        for step in 0..200 {
            if step == 100 && seed % 2 == 0 {
                *store.backend().dead.lock().unwrap() = Some(ChainId(12));
            }
            let id = ChunkId::new([b'k', rng.below(3) as u8]);
            let (ours, model) = (get(&store, &id).await, get(&memory, &id).await);
            assert_eq!(
                ours.as_ref().map(|found| &found.data),
                model.as_ref().map(|found| &found.data),
                "seed {seed} step {step}"
            );
            let data = pattern(1 + rng.below(50) as usize, rng.next());
            let len = rng.below(80) as u32;
            match rng.below(7) {
                5 | 6 => {
                    // Longer than whatever may be there.
                    let data = pattern(140, rng.next());
                    let write = store.write_full(CHAIN, id.clone(), data.clone());
                    write.await.unwrap();
                    let key = (CHAIN, id.clone());
                    let sealed = store.backend().values.lock().unwrap().get(&key).cloned();
                    let sealed = matches!(sealed, Some((_, Content::Sealed(_))));
                    stripes[usize::from(sealed)] += 1;
                    memory.write(CHAIN, id, 0, data).await.unwrap();
                }
                0 => {
                    let write = store.write(CHAIN, id.clone(), len, data.clone());
                    write.await.unwrap();
                    memory.write(CHAIN, id, len, data).await.unwrap();
                }
                1 => {
                    store.resize(CHAIN, id.clone(), len).await.unwrap();
                    memory.resize(CHAIN, id, len).await.unwrap();
                }
                2 => {
                    store.discard(CHAIN, id.clone()).await.unwrap();
                    memory.discard(CHAIN, id).await.unwrap();
                }
                3 => {
                    let expect = |found: &Option<threefs_client::Versioned>| match found {
                        Some(found) if step % 3 != 0 => Expect::Version(found.version),
                        _ => Expect::Absent,
                    };
                    let a = store.put(CHAIN, id.clone(), data.clone(), expect(&ours));
                    let a = a.await.unwrap();
                    let b = memory.put(CHAIN, id, data, expect(&model)).await.unwrap();
                    assert_eq!(a == Decision::Conflict, b == Decision::Conflict);
                }
                _ => {
                    if let (Some(ours), Some(model)) = (ours, model) {
                        let removed = store.remove(CHAIN, id.clone(), ours.version).await;
                        assert!(matches!(removed, Ok(Decision::Applied(_))));
                        memory.remove(CHAIN, id, model.version).await.unwrap();
                    }
                }
            }
        }
        refused += *store.backend().refused.lock().unwrap();
    }
    assert!(refused > 500, "{refused}");
    assert!(stripes.iter().all(|&count| count > 300), "{stripes:?}");
}

/// Each task owns a few bytes of one chunk. None of its completed writes may
/// be undone by a neighbour that writes the same chunk.
#[tokio::test(start_paused = true)]
async fn writers_of_one_chunk_keep_each_others_bytes() {
    for seed in 0..30 {
        let store = ChainStore::over(Late::new(seed, 200), Duration::from_secs(600));
        let store = Arc::new(store);
        let id = ChunkId::new(b"shared");
        let mut tasks = Vec::new();
        for task in 0..6_u32 {
            let (store, id) = (store.clone(), id.clone());
            tasks.push(tokio::spawn(async move {
                let mut last = Bytes::new();
                for round in 0..10 {
                    last = pattern(20, u64::from(task * 100 + round));
                    let write = store.write(CHAIN, id.clone(), task * 20, last.clone());
                    write.await.unwrap();
                    let found = get(&*store, &id).await.unwrap().data;
                    let at = task as usize * 20;
                    assert_eq!(found[at..at + 20], last, "seed {seed} task {task}");
                }
                last
            }));
        }
        let mut expected = Vec::new();
        for task in tasks {
            expected.extend_from_slice(&task.await.unwrap());
        }
        assert_eq!(get(&*store, &id).await.unwrap().data, expected);
    }
}

/// A client with connections of its own.
fn connect(cluster: &Cluster) -> Arc<NetworkStore<Manager>> {
    let config = ClientConfig {
        attempt: Duration::from_secs(2),
        connections: 1,
        ..ClientConfig::default()
    };
    let client = StorageClient::new(Arc::clone(&cluster.manager), config).unwrap();
    Arc::new(NetworkStore::new(Arc::new(client), Duration::from_secs(30)))
}

/// Files and cached blobs on storage servers that fail one after the other
/// while clients write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn clients_work_through_failing_servers() {
    let mut c = Cluster::new("client", 3).await.unwrap();
    let store = connect(&c);
    let (table, version) = (ChainTableId(1), ChainTableVersion(1));
    let tables = ChainTables::default();
    tables.insert(table, version, vec![CHAIN]);
    let meta = MetaStore::open(
        PartitionedKv::open(&c.root.join("meta"), 8, LogOptions::default()).unwrap(),
        // The metadata service has a connection of its own.
        StoredFiles::new(connect(&c), tables.clone(), 4),
        FixedChains {
            table,
            version,
            chains: 1,
        },
        SystemClock,
        Layout::template(table, 2048, 1),
        StoreOptions::default(),
    );
    let meta = meta.await.unwrap();
    let fs = FsClient::start(meta, store.clone(), tables, FsConfig::default());
    let fs = fs.await.unwrap();
    let user = UserInfo {
        uid: Uid(0),
        gid: Gid(0),
        groups: vec![],
    };
    let placement = Placement::new(vec![CHAIN], 1, Spread::Key).unwrap();
    let config = KvCacheConfig::new("models", placement);
    let cache = KvCacheClient::new(store.clone(), ClientId(7), config).unwrap();
    let cache = Arc::new(cache);

    let mut work = tokio::task::JoinSet::new();
    let done = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    for task in 0..6_u64 {
        let (fs, user, cache) = (fs.clone(), user.clone(), cache.clone());
        let (done, stop) = (done.clone(), stop.clone());
        work.spawn(async move {
            use std::sync::atomic::Ordering;
            let path = || PathAt::root(format!("file-{task}"));
            let options = OpenOptions::new(Access::ReadWrite).create(0o600);
            let file = fs.open(&user, path(), options).await.unwrap();
            let mut model = Vec::new();
            let mut rng = Rng(task);
            let mut blobs = 0;
            while !stop.load(Ordering::Relaxed) || blobs < 20 {
                let at = rng.below(9000) as usize;
                let data = pattern(1 + rng.below(3000) as usize, rng.next());
                model.resize(model.len().max(at + data.len()), 0);
                model[at..at + data.len()].copy_from_slice(&data);
                file.write_at(at as u64, data).await.unwrap();
                if blobs % 7 == 6 {
                    let len = rng.below(9000) as usize;
                    model.resize(len, 0);
                    file.truncate(len as u64).await.unwrap();
                }
                let key = BlobKey::root(format!("{task}-{blobs}").into_bytes());
                let write = WriteBlob::new(key, pattern(1500, blobs));
                cache.write(&[write]).await.remove(0).unwrap();
                blobs += 1;
                done.fetch_add(1, Ordering::Relaxed);
            }
            file.close().await.unwrap();
            let file = fs.open(&user, path(), OpenOptions::new(Access::Read)).await;
            let found = file.unwrap().read_at(0, 1 << 20).await.unwrap();
            assert_eq!(found, model, "task {task}");
            for blob in 0..blobs {
                let read = ReadBlob {
                    key: BlobKey::root(format!("{task}-{blob}").into_bytes()),
                    len_hint: 1500,
                };
                let found = cache.read(&[read]).await.remove(0).unwrap().unwrap();
                assert_eq!(found.data, pattern(1500, blob));
            }
        });
    }
    let progress = async |more: usize| {
        let target = done.load(std::sync::atomic::Ordering::Relaxed) + more;
        while done.load(std::sync::atomic::Ordering::Relaxed) < target {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    // Every server fails once, each time the current head.
    // Not through the metadata service, which remembers the last answer.
    progress(1).await;
    let space = store.stats(&[CHAIN]).await.unwrap();
    assert!(space.free_bytes < space.capacity_bytes);
    for _ in 0..3 {
        progress(30).await;
        let head = c.serving()[0];
        c.kill(head);
        // Asks the dead server first, and waits for the managers to drop it.
        let store = store.clone();
        let space = tokio::spawn(async move { store.stats(&[CHAIN]).await });
        assert_eq!(c.expire().await, [NodeId(head)]);
        c.settle().await;
        let space = space.await.unwrap().unwrap();
        assert!(space.free_bytes < space.capacity_bytes);
        progress(30).await;
        c.start(head).await.unwrap();
        c.settle().await;
        assert_eq!(c.serving().len(), 3);
    }
    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    while let Some(result) = work.join_next().await {
        result.unwrap();
    }
    let prefix = Vec::new();
    assert!(store.last(CHAIN, prefix).await.unwrap().is_some());
}
