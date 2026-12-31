//! The chain adapter against the memory store, and all clients on durable
//! three-way replicated chains.

mod support;

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use support::{Rng, pattern, run};
use threefs_chunk::{ChunkEngine, EngineConfig};
use threefs_client::blobkv::PutValue;
use threefs_client::fs::{ChainTables, StoredFiles};
use threefs_client::kvcache::{BlobKey, ReadBlob, WriteBlob, Written};
use threefs_client::{
    Attrs, BlobKvClient, BlobKvConfig, ChunkStore, Decision, Expect, FileStore, FsClient, FsConfig,
    KvCacheClient, KvCacheConfig, MemoryStore, OpenOptions, Placement, ReplicatedStore, Spread,
    Versioned,
};
use threefs_core::{
    ChainId, ChainTableId, ChainTableVersion, ChainVersion, ChunkId, ClientId, Gid, NodeId, Result,
    StatusCode, ThreeFsError, Uid, UserInfo,
};
use threefs_ec::{ChainSet, Config, EcStore, EcWorker, EncodingArgs, Group, MatrixKind};
use threefs_meta::{FixedChains, LogOptions, MetaStore, PartitionedKv, StoreOptions, SystemClock};
use threefs_net::{Clock, SimNetwork, SimTransport, Transport};
use threefs_proto::MessagePacket;
use threefs_proto::services::{Access, Layout, PathAt, RemoveKind};
use threefs_storage::{Chain, LocalChain, ReadRange, Replica};

const CHAIN: ChainId = ChainId(1);
const PEERS: [NodeId; 3] = [NodeId(1), NodeId(2), NodeId(3)];

/// A directory that disappears with the test.
struct Dir(PathBuf);

impl Dir {
    fn new(name: &str) -> Self {
        let name = format!("client-{name}-{}", std::process::id());
        let path = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Loses requests and replies between the coordinator and its replicas.
struct Lossy {
    inner: SimTransport,
    rng: Arc<Mutex<Rng>>,
    per_mille: u64,
}

impl Clock for Lossy {
    fn now_micros(&self) -> u64 {
        self.inner.now_micros()
    }
}

impl Transport for Lossy {
    fn local_node(&self) -> NodeId {
        self.inner.local_node()
    }

    async fn call(&self, to: NodeId, msg: MessagePacket) -> Result<MessagePacket> {
        let lost = || Err(ThreeFsError::new(StatusCode::TimedOut, "injected loss"));
        let dice = self.rng.lock().unwrap().below(1000);
        if dice * 2 < self.per_mille {
            return lost();
        }
        let reply = self.inner.call(to, msg).await?;
        if dice < self.per_mille {
            return lost();
        }
        Ok(reply)
    }
}

type Simulated = ReplicatedStore<(Chain<Lossy>, Vec<NodeId>)>;

type Member = Arc<(Chain<Lossy>, Vec<NodeId>)>;

fn chain(dir: &Dir, id: ChainId, seed: u64, per_mille: u64) -> Member {
    let net = SimNetwork::new(seed, Default::default()).unwrap();
    for node in PEERS {
        let config = EngineConfig {
            slot_size: 1 << 15,
            groups: 2,
        };
        let name = format!("{}-{seed}-{}", id.get(), node.get());
        let engine = ChunkEngine::open_with_config(&dir.0.join(name), config).unwrap();
        let tail = node == PEERS[2];
        let replica = Replica::new(Arc::new(engine), id, ChainVersion(1), tail);
        net.bind(node, move |msg| replica.handle(msg)).unwrap();
    }
    let transport = Lossy {
        inner: net
            .bind(NodeId(9), |_| Err(ThreeFsError::unimplemented("client")))
            .unwrap(),
        rng: Arc::new(Mutex::new(Rng(seed))),
        per_mille,
    };
    let chain = Chain::new(id, ChainVersion(1), PEERS.to_vec(), transport).unwrap();
    Arc::new((chain, PEERS.to_vec()))
}

fn simulated(dir: &Dir, seed: u64, per_mille: u64) -> Simulated {
    let chain = chain(dir, CHAIN, seed, per_mille);
    ReplicatedStore::new([(CHAIN, chain)], Duration::from_secs(5))
}

async fn get(store: &impl ChunkStore, id: &ChunkId) -> Option<Versioned> {
    let range = ReadRange {
        id: id.clone(),
        offset: 0,
        len: 8192,
    };
    store.read(CHAIN, vec![range]).await.unwrap().remove(0)
}

/// With one caller, every update is decided the same way as in memory, no
/// matter which messages are lost.
#[test]
fn lost_messages_do_not_change_any_result() {
    let dir = Dir::new("differential");
    let mut conflicts = 0;
    for seed in 0..12 {
        run(async {
            let store = simulated(&dir, seed, 60);
            let memory = MemoryStore::default();
            let mut rng = Rng(seed ^ 99);
            for step in 0..150 {
                // Some keys extend others, to test prefixes.
                let id = ChunkId::new(&b"aabab"[..1 + rng.below(5) as usize]);
                let data = pattern(rng.below(3000) as usize, rng.next());
                let (ours, model) = (get(&store, &id).await, get(&memory, &id).await);
                let content = |found: &Option<Versioned>| found.as_ref().map(|v| v.data.clone());
                assert_eq!(content(&ours), content(&model), "seed {seed} step {step}");
                match rng.below(6) {
                    0 => {
                        let offset = rng.below(3000) as u32;
                        if data.is_empty() {
                            continue;
                        }
                        let write = store.write(CHAIN, id.clone(), offset, data.clone());
                        write.await.unwrap();
                        memory.write(CHAIN, id, offset, data).await.unwrap();
                    }
                    1 => {
                        let len = rng.below(4000) as u32;
                        store.resize(CHAIN, id.clone(), len).await.unwrap();
                        memory.resize(CHAIN, id, len).await.unwrap();
                    }
                    2 => {
                        store.discard(CHAIN, id.clone()).await.unwrap();
                        memory.discard(CHAIN, id).await.unwrap();
                    }
                    3 => {
                        // Expect the opposite of the truth from time to time.
                        let absent = ours.is_none() ^ (rng.below(4) == 0);
                        let expect = |found: &Option<Versioned>| match (absent, found) {
                            (false, Some(found)) => Expect::Version(found.version),
                            (false, None) => Expect::Version(threefs_core::ChunkVer(999)),
                            (true, _) => Expect::Absent,
                        };
                        let a = store.put(CHAIN, id.clone(), data.clone(), expect(&ours));
                        let a = a.await;
                        let b = memory.put(CHAIN, id, data, expect(&model)).await.unwrap();
                        if let Err(error) = &a {
                            // After a lost message, the value found could have
                            // replaced one that this call created.
                            assert_eq!(error.code(), StatusCode::TimedOut);
                            assert!(absent && b == Decision::Conflict);
                            continue;
                        }
                        let a = a.unwrap();
                        assert_eq!(a == Decision::Conflict, b == Decision::Conflict);
                        conflicts += usize::from(a == Decision::Conflict);
                    }
                    4 => {
                        if let (Some(ours), Some(model)) = (ours, model) {
                            let removed = store.remove(CHAIN, id.clone(), ours.version).await;
                            assert!(matches!(removed, Ok(Decision::Applied(_))));
                            let again = store.remove(CHAIN, id.clone(), ours.version).await;
                            // After a lost message, nobody can tell which of
                            // the two calls removed it. No third version exists.
                            let first = removed.unwrap();
                            let again = again.unwrap();
                            assert!(again == Decision::Conflict || again == first);
                            memory.remove(CHAIN, id, model.version).await.unwrap();
                        }
                    }
                    _ => {
                        let prefix = id.as_bytes()
                            [..rng.below(3).min(id.as_bytes().len() as u64) as usize]
                            .to_vec();
                        let limit = 1 + rng.below(4) as usize;
                        let after = (step % 2 == 0).then_some(id);
                        assert_eq!(
                            store
                                .list(CHAIN, prefix.clone(), after.clone(), limit)
                                .await
                                .unwrap(),
                            memory
                                .list(CHAIN, prefix.clone(), after, limit)
                                .await
                                .unwrap(),
                        );
                        assert_eq!(
                            store.last(CHAIN, prefix.clone()).await.unwrap(),
                            memory.last(CHAIN, prefix).await.unwrap(),
                        );
                    }
                }
            }
        });
    }
    assert!(conflicts > 10, "{conflicts}");
}

/// Updates guarded by the version they read never overwrite each other.
#[test]
fn racing_guarded_updates_are_all_counted() {
    const TASKS: u64 = 6;
    let dir = Dir::new("race");
    let mut unknown = 0;
    for seed in 0..8 {
        run(async {
            let store = Arc::new(simulated(&dir, seed, 40));
            let id = ChunkId::new(b"counter");
            let mut tasks = Vec::new();
            for task in 0..TASKS {
                let (store, id) = (store.clone(), id.clone());
                tasks.push(tokio::spawn(async move {
                    let (mut applied, mut unknown) = (0, 0);
                    for turn in 0..20 {
                        let old = get(&*store, &id).await;
                        let (count, expect) = match &old {
                            Some(old) => {
                                let count = u64::from_be_bytes(old.data[..8].try_into().unwrap());
                                (count, Expect::Version(old.version))
                            }
                            None => (0, Expect::Absent),
                        };
                        // The rest tells the writers apart.
                        let parts = [count + 1, task, turn].map(u64::to_be_bytes);
                        let data = Bytes::from(parts.concat());
                        match store.put(CHAIN, id.clone(), data, expect).await {
                            Ok(Decision::Applied(_)) => applied += 1,
                            Ok(Decision::Conflict) => {}
                            Err(_) => unknown += 1,
                        }
                    }
                    (applied, unknown)
                }));
            }
            let mut sum = (0, 0);
            for task in tasks {
                let (applied, open) = task.await.unwrap();
                sum = (sum.0 + applied, sum.1 + open);
            }
            let last = get(&*store, &id).await.unwrap().data;
            let count = u64::from_be_bytes(last[..8].try_into().unwrap());
            assert!((sum.0..=sum.0 + sum.1).contains(&count), "{sum:?} {count}");
            assert!(count > TASKS);
            unknown += sum.1;
        });
    }
    assert!(unknown > 0, "{unknown}");
}

/// Retry receipts would fill up the chunk after 256 different clients.
#[test]
fn updates_leave_no_receipts() {
    let dir = Dir::new("receipts");
    run(async {
        let store = simulated(&dir, 1, 0);
        let id = ChunkId::new(b"shared");
        for n in 0..300_u32 {
            let data = Bytes::copy_from_slice(&n.to_be_bytes());
            store.write(CHAIN, id.clone(), 0, data).await.unwrap();
        }
        assert_eq!(
            get(&store, &id).await.unwrap().data,
            &299_u32.to_be_bytes()[..]
        );
    });
}

/// Erasure coding works behind the clients' back. Nobody notices, even with
/// one chain of fragments gone and messages lost.
#[test]
fn striped_values_behave_like_any_other() {
    let dir = Dir::new("striped");
    run(async {
        let ids = [CHAIN, ChainId(11), ChainId(12), ChainId(13)];
        let members: Vec<_> = ids.map(|id| (id, chain(&dir, id, 3, 20))).into();
        let store = |without: Option<ChainId>| {
            let members = members.iter().filter(|(id, _)| Some(*id) != without);
            ReplicatedStore::new(members.cloned(), Duration::from_secs(5))
        };
        let (whole, degraded) = (store(None), store(Some(ids[2])));
        let encoding = EncodingArgs {
            matrix: MatrixKind::Cauchy,
            data_fragments: 2,
            parity_fragments: 1,
        };
        let layout = threefs_ec::Layout::new(encoding, ids[1..].to_vec()).unwrap();
        let mut set = ChainSet::default();
        for (id, member) in &members {
            set.insert(*id, &member.0, PEERS.to_vec()).unwrap();
        }
        let group = Group {
            sources: vec![CHAIN],
            layout,
        };
        let config = Config {
            min_len: 1,
            cold_after: Duration::ZERO,
            orphan_after: Duration::ZERO,
            ..Config::default()
        };
        let mut worker = EcWorker::new(EcStore::new(set), vec![group], config);

        let id = |n: u8| ChunkId::new([b'v', n]);
        let mut model: Vec<_> = (0..6)
            .map(|n| pattern(5000 + n, n as u64).to_vec())
            .collect();
        for (n, data) in model.iter().enumerate() {
            let data = Bytes::copy_from_slice(data);
            whole.write(CHAIN, id(n as u8), 0, data).await.unwrap();
        }
        let mut converted = 0;
        for round in 0..12 {
            for step in 0..20 {
                converted += worker.convert(Duration::from_secs(step)).await.converted;
            }
            let store = if round % 2 == 0 { &whole } else { &degraded };
            let ranges: Vec<_> = (0..model.len())
                .map(|n| ReadRange {
                    id: id(n as u8),
                    offset: 100 * round,
                    len: 4000,
                })
                .collect();
            let found = store.read(CHAIN, ranges).await.unwrap();
            for (found, data) in found.iter().zip(&model) {
                let start = 100 * round as usize;
                let end = data.len().min(start + 4000);
                assert_eq!(found.as_ref().unwrap().data, data[start.min(end)..end]);
            }
            let last = store.last(CHAIN, b"v".to_vec()).await.unwrap();
            assert_eq!(last, Some((id(5), model[5].len() as u32)));
            // Partial writes, cuts and guarded updates of a stripe.
            let n = round as usize % 6;
            let key = id(n as u8);
            let old = found[n].as_ref().unwrap().version;
            match round % 3 {
                0 => {
                    let data = pattern(300, round.into());
                    model[n][50..350].copy_from_slice(&data);
                    store.write(CHAIN, key, 50, data).await.unwrap();
                }
                1 => {
                    model[n].truncate(4500);
                    store.resize(CHAIN, key, 4500).await.unwrap();
                }
                _ => {
                    let data = pattern(6000, round.into());
                    model[n] = data.to_vec();
                    let expect = Expect::Version(old);
                    let put = store.put(CHAIN, key.clone(), data.clone(), expect).await;
                    assert!(matches!(put, Ok(Decision::Applied(_))));
                    let late = store.put(CHAIN, key, Bytes::new(), expect).await;
                    assert_eq!(late.unwrap(), Decision::Conflict);
                }
            }
        }
        assert!(converted >= 15, "{converted}");
        for n in 0..6 {
            whole.discard(CHAIN, id(n)).await.unwrap();
        }
        assert_eq!(whole.last(CHAIN, b"v".to_vec()).await.unwrap(), None);
    });
}

/// Everything of one cluster, on disk.
async fn open(root: &Path) -> (FsClient<Meta, Store>, Store) {
    let mut chains = Vec::new();
    for id in [1, 2] {
        let chain = LocalChain::open(&root.join(format!("chain-{id}")))
            .await
            .unwrap();
        chains.push((ChainId(id), Arc::new(chain)));
    }
    let store = Arc::new(ReplicatedStore::new(chains, Duration::from_secs(5)));
    let tables = ChainTables::default();
    let (table, version) = (ChainTableId(1), ChainTableVersion(1));
    tables.insert(table, version, vec![ChainId(1), ChainId(2)]);
    let fixed = FixedChains {
        table,
        version,
        chains: 2,
    };
    let meta = MetaStore::open(
        PartitionedKv::open(&root.join("meta"), 4, LogOptions::default()).unwrap(),
        StoredFiles::new(store.clone(), tables.clone(), 4),
        fixed,
        SystemClock,
        Layout::template(table, 64 << 10, 2),
        StoreOptions::default(),
    )
    .await
    .unwrap();
    let fs = FsClient::new(meta, store.clone(), tables, FsConfig::default());
    (fs, store)
}

type Meta = MetaStore<PartitionedKv, StoredFiles<Store>>;
type Store = Arc<ReplicatedStore<LocalChain>>;

fn caches(store: &Store) -> (KvCacheClient<Store>, BlobKvClient<Store>) {
    let chains = vec![ChainId(1), ChainId(2)];
    let placement = Placement::new(chains.clone(), 2, Spread::Key).unwrap();
    let config = KvCacheConfig::new("cache", placement);
    let cache = KvCacheClient::new(store.clone(), ClientId(1), config).unwrap();
    let config = BlobKvConfig::new([1; 16], chains.clone(), chains);
    let table = BlobKvClient::new(store.clone(), ClientId(1), config).unwrap();
    (cache, table)
}

#[test]
fn everything_survives_a_restart_of_the_whole_cluster() {
    let dir = Dir::new("restart");
    let user = UserInfo {
        uid: Uid(0),
        gid: Gid(0),
        groups: vec![],
    };
    let at = |path: &'static str| PathAt::root(path);
    let data = pattern(300_000, 1);
    let large = pattern(3 << 20, 2);
    let blob = BlobKey::root(&b"blob"[..]);
    let names = [1, 20, 60].map(|len| pattern(len, 3));
    run(async {
        let (fs, store) = open(&dir.0).await;
        let (cache, table) = caches(&store);
        let write = WriteBlob {
            key: blob.clone(),
            data: large.clone(),
            parent: None,
            attrs: Attrs::new(),
            overwrite: false,
        };
        let written = cache.write(&[write]).await.remove(0).unwrap();
        assert!(matches!(written, Written::Stored(_)));
        let values = names.clone().map(|name| {
            // Values of all sizes, from inline to several per chunk.
            let value = name.repeat(1000);
            PutValue::new(name, value)
        });
        for put in table.put(&values, true).await {
            put.unwrap();
        }
        fs.make_directory(&user, at("d"), 0o755, false, None)
            .await
            .unwrap();
        let options = OpenOptions::new(Access::ReadWrite).create(0o644);
        let file = fs.open(&user, at("d/f"), options.clone()).await.unwrap();
        file.write_at(0, data.clone()).await.unwrap();
        file.truncate(200_000).await.unwrap();
        file.append(data.slice(200_000..250_000)).await.unwrap();
        file.close().await.unwrap();
        // This one is never closed. Its session survives as well.
        let file = fs.open(&user, at("open"), options).await.unwrap();
        file.write_at(0, data.slice(..100_000)).await.unwrap();
        file.sync().await.unwrap();
    });
    run(async {
        let (fs, store) = open(&dir.0).await;
        let (cache, table) = caches(&store);
        let read = ReadBlob {
            key: blob,
            len_hint: 0,
        };
        let found = cache.read(&[read]).await.remove(0).unwrap();
        assert_eq!(found.unwrap().data, large);
        for (name, found) in names.iter().zip(table.get(&names).await) {
            assert_eq!(found.unwrap().unwrap().data, name.repeat(1000));
        }
        let options = OpenOptions::new(Access::Read);
        let file = fs.open(&user, at("d/f"), options.clone()).await.unwrap();
        assert_eq!(file.read_at(0, 1 << 20).await.unwrap(), data[..250_000]);
        let file = fs.open(&user, at("open"), options).await.unwrap();
        assert_eq!(file.read_at(0, 1 << 20).await.unwrap(), data[..100_000]);
        // Not through the metadata service, which remembers the last answer.
        // What is free also depends on the disk. One copy counts, and each
        // chunk takes a whole slot.
        let used = async || {
            let chains = [ChainId(1), ChainId(2)];
            let space = store.stats(&chains).await.unwrap();
            assert!(space.capacity_bytes <= (2 * 16 * 256) << 20);
            space.capacity_bytes - space.free_bytes
        };
        let before = used().await;
        let space = fs.stat_filesystem(&user).await.unwrap();
        assert!(space.free_bytes < space.capacity_bytes);
        let options = OpenOptions::new(Access::Write).create(0o644);
        let file = fs.open(&user, at("small"), options).await.unwrap();
        file.write_at(0, data.slice(..10)).await.unwrap();
        file.close().await.unwrap();
        assert_eq!(used().await - before, 1 << 20);
        fs.remove(&user, at("d"), RemoveKind::Recursive)
            .await
            .unwrap();
        assert_eq!(
            code(fs.stat(&user, at("d/f"), true).await),
            StatusCode::NotFound
        );
        assert!(store.last(ChainId(1), vec![0, 0]).await.unwrap().is_some());
    });
}

fn code<T>(result: Result<T>) -> StatusCode {
    result.err().expect("an error").code()
}
