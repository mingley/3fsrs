//! The file client against the real metadata service and a memory store.

mod support;

use std::sync::atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use support::{Flaky, Rng, chains, pattern, run};
use threefs_client::fs::{BlobDirectory, ChainTables, PutMode, RemoteMeta, StoredFiles};
use threefs_client::{File, FsClient, FsConfig, OpenOptions, ReadAt};
use threefs_core::{
    ChainTableId, ChainTableVersion, ClientId, Gid, NodeId, Result, StatusCode, ThreeFsError, Uid,
    UserInfo,
};
use threefs_meta::{
    FixedChains, MetaServer, MetaStore, PartitionedKv, StoreOptions, SystemClock, WallClock,
};
use threefs_proto::services::*;
use tokio::sync::Notify;

const CHUNK: u32 = 1000;
const HOUR: i64 = 3_600_000_000;

/// Real time plus an offset that a test can move.
#[derive(Clone, Default)]
struct Shifted(Arc<AtomicI64>);

impl WallClock for Shifted {
    fn now_micros(&self) -> i64 {
        SystemClock.now_micros() + self.0.load(Ordering::Relaxed)
    }
}

type Store = MetaStore<PartitionedKv, StoredFiles<Flaky>>;

/// Loses requests and replies on a seeded schedule.
#[derive(Clone)]
struct Meta {
    store: Store,
    /// Per mille of calls to fail, half of them after they took effect.
    fail: Arc<AtomicU64>,
    /// Fail one call after this many, once it took effect.
    lose: Arc<AtomicUsize>,
    calls: Arc<AtomicUsize>,
    rng: Arc<Mutex<Rng>>,
}

impl Meta {
    async fn call<T>(&self, call: impl Future<Output = Result<T>> + Send) -> Result<T> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        let lost = || Err(ThreeFsError::new(StatusCode::TimedOut, "injected fault"));
        let dice = self.rng.lock().unwrap().below(1000);
        let limit = self.fail.load(Ordering::Relaxed);
        if dice * 2 < limit {
            return lost();
        }
        // Others can run before the request and before its reply arrives.
        for _ in 0..dice % 3 {
            tokio::task::yield_now().await;
        }
        let result = call.await;
        for _ in 0..dice % 4 {
            tokio::task::yield_now().await;
        }
        let lose = self.lose.load(Ordering::Relaxed);
        self.lose.store(lose.saturating_sub(1), Ordering::Relaxed);
        if dice < limit || lose == 1 {
            return lost();
        }
        result
    }
}

macro_rules! forward {
    ($($method:ident: $request:ident -> $response:ident),+ $(,)?) => {
        impl MetaService for Meta {
            $(async fn $method(&self, request: $request) -> Result<$response> {
                self.call(self.store.$method(request)).await
            })+
        }
    };
}

forward! {
    stat_path: StatPath -> Inode,
    stat_inodes: StatInodes -> InodeBatch,
    open_file: OpenFile -> OpenedFile,
    create_file: CreateFile -> OpenedFile,
    sync_file: SyncFile -> Inode,
    close_file: CloseFile -> Inode,
    make_directory: MakeDirectory -> Inode,
    make_symlink: MakeSymlink -> Inode,
    make_special: MakeSpecial -> Inode,
    make_link: MakeLink -> Inode,
    remove_entry: RemoveEntry -> MetaDone,
    rename_entry: RenameEntry -> Inode,
    list_directory: ListDirectory -> DirectoryPage,
    set_attributes: SetAttributes -> Inode,
    real_path: RealPath -> AbsolutePath,
    lock_directory: LockDirectory -> MetaDone,
    keep_alive: KeepAlive -> Lease,
    prune_sessions: PruneSessions -> MetaDone,
    stat_filesystem: StatFilesystem -> FilesystemStats,
    start_migration: StartMigration -> Migration,
    step_migration: StepMigration -> Inode,
}

type Fs = FsClient<Meta, Flaky>;

struct Cluster {
    meta: Meta,
    data: Flaky,
    tables: ChainTables,
    clock: Shifted,
}

impl Cluster {
    async fn new(seed: u64) -> Self {
        let data = Flaky::seeded(seed, 0);
        let tables = ChainTables::default();
        tables.insert(ChainTableId(1), ChainTableVersion(1), chains(1..=5));
        let fixed = FixedChains {
            table: ChainTableId(1),
            version: ChainTableVersion(1),
            chains: 5,
        };
        let clock = Shifted::default();
        let store = MetaStore::open(
            PartitionedKv::in_memory(4).unwrap(),
            StoredFiles::new(data.clone(), tables.clone(), 4),
            fixed,
            clock.clone(),
            Layout::template(ChainTableId(1), CHUNK, 3),
            StoreOptions::default(),
        )
        .await
        .unwrap();
        let meta = Meta {
            store,
            fail: Arc::default(),
            lose: Arc::default(),
            calls: Arc::default(),
            rng: Arc::new(Mutex::new(Rng(seed ^ 77))),
        };
        Self {
            meta,
            data,
            tables,
            clock,
        }
    }

    fn client(&self) -> Fs {
        let tables = self.tables.clone();
        FsClient::new(
            self.meta.clone(),
            self.data.clone(),
            tables,
            FsConfig::default(),
        )
    }

    fn later(&self, micros: i64) {
        self.clock.0.fetch_add(micros, Ordering::Relaxed);
    }
}

fn root() -> UserInfo {
    UserInfo {
        uid: Uid(0),
        gid: Gid(0),
        groups: vec![],
    }
}

fn at(path: &str) -> PathAt {
    PathAt::root(path.to_owned())
}

fn code<T>(result: Result<T>) -> StatusCode {
    result.err().expect("an error").code()
}

const RW: OpenOptions = OpenOptions::new(Access::ReadWrite);

async fn length(fs: &Fs, path: &str) -> u64 {
    let inode = fs.stat(&root(), at(path), true).await.unwrap();
    inode.file().unwrap().length
}

async fn contents(fs: &Fs, path: &str) -> Bytes {
    let options = OpenOptions::new(Access::Read);
    let file = fs.open(&root(), at(path), options).await.unwrap();
    file.read_at(0, 1 << 20).await.unwrap()
}

/// Repeat what storage faults interrupted, as an application would.
macro_rules! insist {
    ($call:expr) => {
        loop {
            match $call.await {
                Err(error) if error.code() == StatusCode::TimedOut => {}
                result => break result.unwrap(),
            }
        }
    };
}

/// Two clients with faults everywhere. A client sees all that others synced.
#[test]
fn random_operations_match_byte_vectors() {
    const FILES: usize = 2;
    let mut checked = 0;
    for seed in 0..60 {
        run(async {
            let mut rng = Rng(seed);
            let cluster = Cluster::new(seed).await;
            let clients = [cluster.client(), cluster.client()];
            let mut model = vec![Vec::<u8>::new(); FILES];
            for file in 0..FILES {
                let options = RW.create(0o600).exclusive();
                let path = at(&format!("f{file}"));
                let file = clients[0].open(&root(), path, options).await.unwrap();
                file.close().await.unwrap();
            }
            cluster.meta.fail.store(150, Ordering::Relaxed);
            cluster.data.0.fail.store(100, Ordering::Relaxed);
            let mut open: Vec<Option<File<Meta, Flaky>>> = (0..FILES * 3).map(|_| None).collect();
            for _ in 0..80 {
                let slot = rng.below(open.len() as u64) as usize;
                let name = slot % FILES;
                let path = format!("f{name}");
                let client = &clients[slot / FILES % 2];
                if open[slot].is_none() {
                    let mut options = RW.create(0o600);
                    if rng.below(5) == 0 {
                        for other in open.iter().skip(name).step_by(FILES).flatten() {
                            insist!(other.sync());
                        }
                        options = options.truncate();
                        model[name].clear();
                    }
                    open[slot] = Some(insist!(client.open(&root(), at(&path), options.clone())));
                    continue;
                }
                let action = rng.below(10);
                if action >= 4 {
                    // These depend on what the other handles did.
                    for other in open.iter().skip(name).step_by(FILES).flatten() {
                        if rng.below(2) == 0 {
                            insist!(other.sync_lazy());
                        } else {
                            insist!(other.sync());
                        }
                    }
                }
                let file = open[slot].as_ref().unwrap();
                let bytes = &mut model[name];
                match action {
                    0..=2 => {
                        let data = pattern(rng.below(2500) as usize, rng.next());
                        let offset = rng.below(6000) as usize;
                        insist!(file.write_at(offset as u64, data.clone()));
                        if !data.is_empty() {
                            bytes.resize(bytes.len().max(offset + data.len()), 0);
                            bytes[offset..offset + data.len()].copy_from_slice(&data);
                        }
                        // One's own writes are visible without a sync.
                        let read = file.read_at(offset as u64, data.len()).await.unwrap();
                        assert_eq!(read, data, "seed {seed}");
                    }
                    3 => {
                        insist!(file.close());
                        assert_eq!(
                            code(file.write_at(0, Bytes::new()).await),
                            StatusCode::InvalidArgument
                        );
                        open[slot] = None;
                    }
                    4 => {
                        let size = rng.below(7000);
                        insist!(file.truncate(size));
                        bytes.resize(size as usize, 0);
                    }
                    5 => {
                        let data = pattern(1 + rng.below(1500) as usize, rng.next());
                        // An append with an unknown outcome is not repeated.
                        cluster.data.heal();
                        let offset = file.append(data.clone()).await.unwrap();
                        cluster.data.0.fail.store(100, Ordering::Relaxed);
                        assert_eq!(offset, bytes.len() as u64, "seed {seed}");
                        bytes.extend_from_slice(&data);
                    }
                    6 => {
                        assert_eq!(
                            length(client, &path).await,
                            bytes.len() as u64,
                            "seed {seed}"
                        );
                    }
                    _ => {
                        let offset = rng.below(8000);
                        let len = rng.below(5000) as usize;
                        let read = file.read_at(offset, len).await.unwrap();
                        let start = bytes.len().min(offset as usize);
                        let end = bytes.len().min(offset as usize + len);
                        assert_eq!(read, bytes[start..end], "seed {seed}");
                        checked += 1;
                    }
                }
            }
            for file in open.iter().flatten() {
                insist!(file.close());
            }
            for (name, bytes) in model.iter().enumerate() {
                let path = format!("f{name}");
                assert_eq!(length(&clients[1], &path).await, bytes.len() as u64);
                assert_eq!(contents(&clients[0], &path).await, bytes[..]);
            }
            // With all sessions closed, removal frees every chunk.
            for name in 0..FILES {
                let path = at(&format!("f{name}"));
                clients[0]
                    .remove(&root(), path, RemoveKind::File)
                    .await
                    .unwrap();
            }
            cluster.data.heal();
            cluster.later(HOUR);
            for _ in 0..3 {
                cluster.meta.store.collect().await.unwrap();
                cluster.later(HOUR);
            }
            assert_eq!(cluster.data.live(), 0, "seed {seed}");
        });
    }
    assert!(checked > 500, "{checked}");
}

#[test]
fn expired_sessions_are_opened_again() {
    run(async {
        let cluster = Cluster::new(1).await;
        let fs = cluster.client();
        let expire = || async {
            cluster.later(HOUR);
            let done = cluster.meta.store.collect().await.unwrap();
            assert_eq!(done.sessions, 1);
        };
        let options = RW.create(0o600);
        let file = fs.open(&root(), at("f"), options).await.unwrap();

        file.write_at(0, pattern(1500, 1)).await.unwrap();
        expire().await;
        // The service took the length from storage.
        assert_eq!(length(&fs, "f").await, 1500);
        file.write_at(1500, pattern(1500, 2)).await.unwrap();
        file.sync().await.unwrap();
        assert_eq!(length(&fs, "f").await, 3000);

        expire().await;
        file.truncate(700).await.unwrap();
        assert_eq!(length(&fs, "f").await, 700);

        file.write_at(700, pattern(2000, 3)).await.unwrap();
        expire().await;
        file.close().await.unwrap();
        assert_eq!(length(&fs, "f").await, 2700);

        // With a lease, the same time passes without harm.
        let file = fs.open(&root(), at("f"), RW).await.unwrap();
        for _ in 0..4 {
            assert_eq!(fs.maintain().await.unwrap(), Duration::from_secs(100));
            cluster.later(600_000_000);
            assert_eq!(cluster.meta.store.collect().await.unwrap().sessions, 0);
        }
        file.close().await.unwrap();
    });
}

#[test]
fn dropped_files_are_settled_in_the_background() {
    run(async {
        let cluster = Cluster::new(1).await;
        let fs = cluster.client();
        let options = RW.create(0o600);
        let file = fs.open(&root(), at("f"), options).await.unwrap();
        file.write_at(0, pattern(3500, 1)).await.unwrap();
        drop(file);
        assert_eq!(length(&fs, "f").await, 0);
        fs.maintain().await.unwrap();
        assert_eq!(length(&fs, "f").await, 3500);
        fs.remove(&root(), at("f"), RemoveKind::File).await.unwrap();
        cluster.later(HOUR);
        cluster.meta.store.collect().await.unwrap();
        cluster.meta.store.collect().await.unwrap();
        assert_eq!(cluster.data.live(), 0);
    });
}

#[test]
fn an_open_file_outlives_its_name() {
    run(async {
        let cluster = Cluster::new(1).await;
        let fs = cluster.client();
        let writer = fs.open(&root(), at("f"), RW.create(0o600)).await.unwrap();
        writer.write_at(0, pattern(3500, 1)).await.unwrap();
        writer.close().await.unwrap();
        drop(writer);
        let read = OpenOptions::new(Access::Read);
        let first = fs.open(&root(), at("f"), read.clone()).await.unwrap();
        let second = fs.open(&root(), at("f"), read).await.unwrap();
        fs.remove(&root(), at("f"), RemoveKind::File).await.unwrap();
        drop(first);
        let mut waited = 0;
        while waited < HOUR {
            let pause = fs.maintain().await.unwrap().as_micros() as i64;
            cluster.later(pause);
            waited += pause;
            cluster.meta.store.collect().await.unwrap();
        }
        assert_eq!(second.read_at(0, 4000).await.unwrap(), pattern(3500, 1));
        drop(second);
        fs.maintain().await.unwrap();
        cluster.later(HOUR);
        cluster.meta.store.collect().await.unwrap();
        assert_eq!(cluster.data.live(), 0);
    });
}

#[test]
fn a_file_moves_to_another_layout_while_it_is_read() {
    run(async {
        let cluster = Cluster::new(3).await;
        let (fs, other) = (cluster.client(), cluster.client());
        let file = fs.open(&root(), at("f"), RW.create(0o600)).await.unwrap();
        // A hole in the middle, and an odd end.
        file.write_at(0, pattern(3500, 1)).await.unwrap();
        file.write_at(20_000, pattern(777, 2)).await.unwrap();
        file.truncate(30_001).await.unwrap();
        file.close().await.unwrap();
        drop(file);
        let whole = contents(&fs, "f").await;
        let old_chunks = cluster.data.live();
        let read = OpenOptions::new(Access::Read);
        let reader = other.open(&root(), at("f"), read).await.unwrap();

        for (chunk, stripe) in [(700, 5), (4096, 1), (CHUNK, 2)] {
            let layout = Layout::template(ChainTableId(1), chunk, stripe);
            let moved = fs.migrate(&root(), at("f"), layout).await.unwrap();
            let file = moved.file().unwrap();
            assert_eq!((file.layout.chunk_size, file.length), (chunk, 30_001));
            assert!(cluster.data.live() > old_chunks, "nothing goes at once");
            assert_eq!(contents(&fs, "f").await, whole);
            cluster.later(HOUR);
            cluster.meta.store.collect().await.unwrap();
            // Opened before the first move, and only its present chunks exist.
            assert_eq!(reader.read_at(0, 40_000).await.unwrap(), whole);
        }
        assert!(cluster.data.live() <= old_chunks, "holes stay holes");

        // A writer goes first. The copy in its way disappears.
        let start = StartMigration {
            caller: Caller {
                uid: Uid(0),
                gid: Gid(0),
                groups: vec![],
                client: ClientId(5),
                request: 1,
            },
            inode: reader.inode().id,
            layout: Layout::template(ChainTableId(1), 512, 1),
        };
        let started = cluster.meta.store.start_migration(start).await.unwrap();
        let mut copy = started.inode.clone();
        copy.file_mut().unwrap().layout = started.target;
        let before = cluster.data.live();
        threefs_client::fs::FileData::new(&copy, &cluster.tables)
            .unwrap()
            .write(&cluster.data, 4, 0, pattern(2000, 9))
            .await
            .unwrap();
        assert_eq!(cluster.data.live(), before + 4);
        let writer = fs.open(&root(), at("f"), RW).await.unwrap();
        let layout = Layout::template(ChainTableId(1), 512, 1);
        let refused = other.migrate(&root(), at("f"), layout.clone()).await;
        assert_eq!(code(refused), StatusCode::LockHeld);
        cluster.later(600_000_000);
        cluster.meta.store.collect().await.unwrap();
        assert_eq!(cluster.data.live(), before);

        // This writer falls silent, and the file moves without its last write.
        writer.write_at(0, pattern(10, 3)).await.unwrap();
        writer.sync().await.unwrap();
        cluster.later(HOUR);
        cluster.meta.store.collect().await.unwrap();
        other.migrate(&root(), at("f"), layout).await.unwrap();
        assert_eq!(contents(&fs, "f").await[..10], pattern(10, 3));
        writer.write_at(0, pattern(10, 4)).await.unwrap();
        assert_eq!(code(writer.close().await), StatusCode::VersionMismatch);
        assert_eq!(contents(&fs, "f").await[..10], pattern(10, 3));
        drop(writer);
        fs.maintain().await.unwrap();

        fs.remove(&root(), at("f"), RemoveKind::File).await.unwrap();
        cluster.later(HOUR);
        cluster.meta.store.collect().await.unwrap();
        cluster.meta.store.collect().await.unwrap();
        assert_eq!(cluster.data.live(), 0);
    });
}

#[test]
fn an_interrupted_write_leaves_no_hidden_data() {
    run(async {
        let cluster = Cluster::new(1).await;
        let fs = cluster.client();
        let file = fs.open(&root(), at("f"), RW.create(0o600)).await;
        let file = file.unwrap();
        // Only the first of four chunks is written.
        cluster.data.0.cut.store(2, Ordering::Relaxed);
        let failed = file.write_at(0, pattern(4000, 1)).await;
        assert_eq!(code(failed), StatusCode::TimedOut);
        cluster.data.0.cut.store(0, Ordering::Relaxed);
        file.sync().await.unwrap();
        assert_eq!(length(&fs, "f").await, 1000);

        // Cancelled once it reached storage.
        let write = file.write_at(5000, pattern(1000, 2));
        let updates = &cluster.data.0.updates;
        let before = updates.load(Ordering::Relaxed);
        let applied = async {
            while updates.load(Ordering::Relaxed) == before {
                tokio::task::yield_now().await;
            }
        };
        tokio::select! {
            biased;
            () = applied => {}
            done = write => panic!("not cancelled: {done:?}"),
        }
        file.close().await.unwrap();
        let shown = length(&fs, "f").await;
        assert_eq!(shown, 6000);
        assert_eq!(contents(&fs, "f").await[5000..], pattern(1000, 2));
    });
}

/// Every request can lose its reply without taking effect twice.
#[test]
fn lost_replies_are_harmless() {
    run(async {
        let cluster = Cluster::new(1).await;
        let fs = cluster.client();
        let user = root();
        let lose = |after| cluster.meta.lose.store(after, Ordering::Relaxed);
        lose(1);
        let made = fs.make_directory(&user, at("d"), 0o700, false, None);
        made.await.unwrap();
        lose(1);
        let options = RW.create(0o600).exclusive();
        let file = fs.open(&user, at("d/f"), options).await.unwrap();
        file.write_at(0, pattern(2500, 1)).await.unwrap();
        lose(1);
        file.sync().await.unwrap();
        lose(1);
        file.truncate(100).await.unwrap();
        assert_eq!(file.inode().file().unwrap().truncate_version, 1);
        lose(1);
        file.close().await.unwrap();
        lose(1);
        let renamed = fs.rename(&user, at("d/f"), at("g"), RenameKind::NoReplace);
        renamed.await.unwrap();
        lose(1);
        fs.remove(&user, at("d"), RemoveKind::Directory)
            .await
            .unwrap();
        assert_eq!(contents(&fs, "g").await, pattern(2500, 1)[..100]);
        assert_eq!(cluster.meta.lose.load(Ordering::Relaxed), 0);
    });
}

#[test]
fn concurrent_writes_and_syncs_lose_nothing() {
    for seed in 0..10 {
        run(async {
            let cluster = Cluster::new(seed).await;
            let fs = cluster.client();
            let file = fs.open(&root(), at("f"), RW.create(0o600)).await;
            let file = Arc::new(file.unwrap());
            let mut tasks = Vec::new();
            for part in 0..40 {
                let file = file.clone();
                let fs = fs.clone();
                tasks.push(tokio::spawn(async move {
                    let data = pattern(700, part);
                    let offset = part * 700;
                    file.write_at(offset, data).await.unwrap();
                    if part % 3 == 0 {
                        file.sync().await.unwrap();
                        assert!(length(&fs, "f").await >= offset + 700);
                    }
                    let tail = pattern(300, part + 100);
                    let end = file.append(tail.clone()).await.unwrap();
                    (end, tail)
                }));
            }
            let mut tails = Vec::new();
            for task in tasks {
                tails.push(task.await.unwrap());
            }
            tails.sort_unstable_by_key(|(end, _)| *end);
            for pair in tails.windows(2) {
                assert!(pair[0].0 + 300 <= pair[1].0, "seed {seed}");
            }
            file.close().await.unwrap();
            assert_eq!(
                length(&fs, "f").await,
                contents(&fs, "f").await.len() as u64
            );
        });
    }
}

/// Let the next file update apply, but keep its reply until notified.
fn hold(store: &Flaky) -> Arc<Notify> {
    let reply = Arc::new(Notify::new());
    *store.0.hold.lock().unwrap() = Some(reply.clone());
    reply
}

async fn held(store: &Flaky) {
    while store.0.hold.lock().unwrap().is_some() {
        tokio::task::yield_now().await;
    }
}

async fn settle() {
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
}

#[test]
fn waiting_writes_of_a_chunk_go_out_together() {
    run(async {
        let cluster = Cluster::new(1).await;
        let store = &cluster.data;
        let fs = cluster.client();
        let file = fs.open(&root(), at("f"), RW.create(0o600)).await;
        let file = Arc::new(file.unwrap());
        let write = |offset: u64, data: Bytes| {
            let file = file.clone();
            tokio::spawn(async move { file.write_at(offset, data).await })
        };
        let data = pattern(900, 1);
        let before = store.0.updates.load(Ordering::Relaxed);
        let first = hold(store);
        let mut writes = vec![write(0, data.slice(..100))];
        held(store).await;
        for part in 1..9 {
            writes.push(write(
                part * 100,
                data.slice(part as usize * 100..).slice(..100),
            ));
        }
        settle().await;
        // One leaves the line, and nothing of it may be written.
        writes.remove(5).abort();
        settle().await;
        let second = hold(store);
        first.notify_one();
        held(store).await;
        // The one that started the shared update leaves while it runs.
        writes.remove(1).abort();
        settle().await;
        second.notify_one();
        for write in writes {
            write.await.unwrap().unwrap();
        }
        assert_eq!(store.0.updates.load(Ordering::Relaxed) - before, 3);
        let mut expected = data.to_vec();
        expected[500..600].fill(0);
        file.sync().await.unwrap();
        assert_eq!(contents(&fs, "f").await, expected);
        file.truncate(0).await.unwrap();
        file.close().await.unwrap();
        assert_eq!(contents(&fs, "f").await, Bytes::new());
    });
}

/// Every task owns some bytes of each chunk. It rewrites them, gives up at
/// random, and repeats what failed. No write of its neighbours may bring back
/// older bytes.
#[test]
fn combined_writes_never_bring_back_old_bytes() {
    const TASKS: u64 = 12;
    const PART: u64 = 50;
    for seed in 0..40 {
        run(async {
            let cluster = Cluster::new(seed).await;
            let fs = cluster.client();
            let file = fs.open(&root(), at("f"), RW.create(0o600)).await;
            let file = Arc::new(file.unwrap());
            cluster.data.0.fail.store(100, Ordering::Relaxed);
            let mut tasks = Vec::new();
            for task in 0..TASKS {
                let file = file.clone();
                tasks.push(tokio::spawn(async move {
                    let mut rng = Rng(seed * 100 + task);
                    let mut last = Bytes::new();
                    for round in 0..15 {
                        last = pattern(PART as usize, task * 100 + round);
                        loop {
                            let patience = rng.below(60);
                            let give_up = async {
                                for _ in 0..patience {
                                    tokio::task::yield_now().await;
                                }
                            };
                            tokio::select! {
                                biased;
                                Ok(()) = file.write_at(task * PART, last.clone()) => break,
                                () = give_up => {}
                            }
                        }
                        let now = file.read_at(task * PART, PART as usize).await.unwrap();
                        assert_eq!(now, last, "seed {seed} task {task} round {round}");
                    }
                    last
                }));
            }
            let mut expected = Vec::new();
            for task in tasks {
                expected.extend_from_slice(&task.await.unwrap());
            }
            cluster.data.heal();
            file.close().await.unwrap();
            assert_eq!(contents(&fs, "f").await, expected, "seed {seed}");
        });
    }
}

/// The service must not take the end of a write for current if another client
/// cut the file in the meantime.
#[test]
fn a_write_races_with_a_truncation() {
    let mut outcomes = [0, 0];
    // Threads of the metadata service make the order vary, so go on until
    // both orders were seen.
    for seed in 0..5000 {
        if seed >= 100 && outcomes.iter().all(|&count| count > 3) {
            break;
        }
        run(async {
            let cluster = Cluster::new(seed).await;
            let (a, b) = (cluster.client(), cluster.client());
            let file = a.open(&root(), at("f"), RW.create(0o600)).await.unwrap();
            file.write_at(0, pattern(3000, 1)).await.unwrap();
            file.sync().await.unwrap();
            let user = root();
            let refresh = async {
                for _ in 0..8 {
                    file.length().await.unwrap();
                }
            };
            let (written, cut, ()) = tokio::join!(
                file.write_at(3000, pattern(1000, 2)),
                b.truncate(&user, at("f"), 10),
                refresh,
            );
            written.unwrap();
            cut.unwrap();
            file.close().await.unwrap();
            let space = a.stat_filesystem(&user).await.unwrap();
            let survived = space.capacity_bytes - space.free_bytes > 10;
            let expected = if survived { 4000 } else { 10 };
            assert_eq!(length(&b, "f").await, expected, "seed {seed}");
            outcomes[usize::from(survived)] += 1;
        });
    }
    assert!(outcomes.iter().all(|&count| count > 3), "{outcomes:?}");
}

#[test]
fn a_late_reply_does_not_restore_a_cut_length() {
    run(async {
        let cluster = Cluster::new(1).await;
        let (a, b) = (cluster.client(), cluster.client());
        let file = a.open(&root(), at("f"), RW.create(0o600)).await.unwrap();
        file.write_at(0, pattern(500, 1)).await.unwrap();
        file.sync().await.unwrap();
        let reply = Arc::new(Notify::new());
        *cluster.data.0.hold.lock().unwrap() = Some(reply.clone());
        let cut = async {
            tokio::task::yield_now().await;
            while cluster.data.0.hold.lock().unwrap().is_some() {
                tokio::task::yield_now().await;
            }
            b.truncate(&root(), at("f"), 10).await.unwrap();
            assert_eq!(file.length().await.unwrap(), 10);
            reply.notify_one();
        };
        let (written, ()) = tokio::join!(file.write_at(500, pattern(400, 2)), cut);
        written.unwrap();
        assert_eq!(file.length().await.unwrap(), 10);
        file.close().await.unwrap();
        assert_eq!(length(&b, "f").await, 10);
    });
}

#[test]
fn a_failed_report_is_repeated() {
    run(async {
        let cluster = Cluster::new(1).await;
        let config = FsConfig {
            retry_for: Duration::ZERO,
            ..FsConfig::default()
        };
        let tables = cluster.tables.clone();
        let fs = FsClient::new(cluster.meta.clone(), cluster.data.clone(), tables, config);
        let file = fs.open(&root(), at("f"), RW.create(0o600)).await.unwrap();
        file.write_at(0, pattern(1500, 1)).await.unwrap();
        cluster.meta.fail.store(2000, Ordering::Relaxed);
        assert_eq!(code(file.sync().await), StatusCode::TimedOut);
        assert_eq!(code(file.close().await), StatusCode::TimedOut);
        cluster.meta.fail.store(0, Ordering::Relaxed);
        file.sync().await.unwrap();
        assert_eq!(length(&fs, "f").await, 1500);
        file.close().await.unwrap();
    });
}

#[test]
fn reads_and_attributes_follow_other_clients() {
    run(async {
        let cluster = Cluster::new(1).await;
        let (a, b) = (cluster.client(), cluster.client());
        let writer = a.open(&root(), at("f"), RW.create(0o600)).await.unwrap();
        let options = OpenOptions::new(Access::Read);
        let reader = b.open(&root(), at("f"), options).await.unwrap();
        assert!(reader.read_at(0, 10).await.unwrap().is_empty());
        let denied = reader.write_at(0, pattern(1, 1)).await;
        assert_eq!(code(denied), StatusCode::PermissionDenied);

        // The service records small growth lazily. Nobody notices.
        for end in 1..=5_u64 {
            writer.write_at(end * 100 - 1, pattern(1, 1)).await.unwrap();
            writer.sync_lazy().await.unwrap();
            assert_eq!(length(&b, "f").await, end * 100);
            let page = b.list(&root(), at(""), "", 0, true).await.unwrap();
            let inode = page.entries[0].attributes.as_ref().unwrap();
            assert_eq!(inode.file().unwrap().length, end * 100);
            assert_eq!(
                reader.read_at(0, 1000).await.unwrap().len() as u64,
                end * 100
            );
        }
        let recorded = cluster.meta.store.stat_inodes(StatInodes {
            inodes: vec![writer.inode().id],
        });
        let recorded = recorded.await.unwrap().inodes.remove(0).unwrap();
        assert!(recorded.file().unwrap().lazy_length);

        // The reader still remembers a longer file.
        writer.truncate(50).await.unwrap();
        assert_eq!(reader.read_at(0, 1000).await.unwrap().len(), 50);

        // A full read needs no metadata.
        let calls = cluster.meta.calls.load(Ordering::Relaxed);
        assert_eq!(reader.read_at(0, 50).await.unwrap().len(), 50);
        assert_eq!(cluster.meta.calls.load(Ordering::Relaxed), calls);

        // Unsynced data that another client cut off does not come back.
        writer.write_at(50, pattern(3000, 1)).await.unwrap();
        writer.sync().await.unwrap();
        writer.write_at(3050, pattern(1000, 1)).await.unwrap();
        b.truncate(&root(), at("f"), 10).await.unwrap();
        assert_eq!(writer.read_at(0, 9000).await.unwrap().len(), 10);
        writer.close().await.unwrap();
        assert_eq!(length(&b, "f").await, 10);
    });
}

#[test]
fn names_and_attributes() {
    run(async {
        let cluster = Cluster::new(1).await;
        let fs = cluster.client();
        let user = root();
        fs.make_directory(&user, at("a/b"), 0o755, true, None)
            .await
            .unwrap();
        let file = fs.open(&user, at("a/b/f"), RW.create(0o644)).await.unwrap();
        file.write_at(0, pattern(1234, 1)).await.unwrap();
        file.close().await.unwrap();
        fs.make_symlink(&user, at("s"), "a/b").await.unwrap();
        let path = fs.real_path(&user, at("s/f")).await.unwrap();
        assert_eq!(path, "/a/b/f");
        let linked = fs.make_link(&user, at("s/f"), true, at("a/g")).await;
        assert_eq!(linked.unwrap().links, 2);
        fs.make_special(&user, at("p"), 0o600, SpecialKind::Fifo)
            .await
            .unwrap();
        let page = fs.list(&user, at(""), "a", 0, false).await.unwrap();
        let names: Vec<_> = page.entries.iter().map(|entry| &entry.name[..]).collect();
        assert_eq!(names, [b"p", b"s"]);
        let changed = fs.set_attributes(&user, at("a/g"), true, |change| {
            change.mode = Some(0o400);
        });
        assert_eq!(changed.await.unwrap().acl.mode, 0o400);

        let other = UserInfo {
            uid: Uid(5),
            gid: Gid(5),
            groups: vec![],
        };
        let denied = fs.open(&other, at("a/g"), OpenOptions::new(Access::Read));
        assert_eq!(code(denied.await), StatusCode::PermissionDenied);
        let directory = fs
            .open(&user, at("a"), OpenOptions::new(Access::Read))
            .await;
        assert_eq!(code(directory), StatusCode::IsDirectory);
        let twice = fs
            .open(&user, at("a/g"), RW.create(0o600).exclusive())
            .await;
        assert_eq!(code(twice), StatusCode::AlreadyExists);
        let missing = fs.open(&user, at("x"), RW).await;
        assert_eq!(code(missing), StatusCode::NotFound);

        let directory = fs.stat(&user, at("a"), true).await.unwrap().id;
        fs.lock_directory(&user, directory, LockAction::Take)
            .await
            .unwrap();
        let held = cluster.client();
        let held = held
            .lock_directory(&user, directory, LockAction::Take)
            .await;
        assert_eq!(code(held), StatusCode::LockHeld);
        let space = fs.stat_filesystem(&user).await.unwrap();
        assert_eq!(space.capacity_bytes - space.free_bytes, 1234);
        let inodes = fs.stat_inodes(vec![directory, threefs_core::InodeId(9999)]);
        assert!(matches!(&inodes.await.unwrap()[..], [Some(_), None]));
    });
}

#[test]
fn a_remote_service_can_restart() {
    run(async {
        let cluster = Cluster::new(1).await;
        let store = cluster.meta.store.clone();
        let interval = Duration::from_secs(60);
        let any = ([127, 0, 0, 1], 0).into();
        let server = MetaServer::start(any, store.clone(), interval)
            .await
            .unwrap();
        let addr = server.local_addr();
        // Nobody listens at the first address.
        let servers = vec![(NodeId(1), ([127, 0, 0, 1], 1).into()), (NodeId(2), addr)];
        let meta = RemoteMeta::new(NodeId(9), servers).unwrap();
        let tables = cluster.tables.clone();
        let fs = FsClient::start(meta, cluster.data.clone(), tables, FsConfig::default())
            .await
            .unwrap();
        let user = root();
        let file = fs.open(&user, at("f"), RW.create(0o600)).await.unwrap();
        file.write_at(0, pattern(5000, 1)).await.unwrap();
        drop(server);
        let restart = async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            MetaServer::start(addr, store, interval).await.unwrap()
        };
        let (synced, _server) = tokio::join!(file.sync(), restart);
        synced.unwrap();
        file.close().await.unwrap();
        let options = OpenOptions::new(Access::Read);
        let file = fs.open(&user, at("f"), options).await.unwrap();
        assert_eq!(file.read_at(0, 9999).await.unwrap(), pattern(5000, 1));
    });
}

async fn blobs(fs: &Fs, user: &UserInfo, path: &str) -> BlobDirectory<Meta, Flaky> {
    fs.blob_directory(user, at(path)).await.unwrap()
}

async fn whole(directory: &BlobDirectory<Meta, Flaky>, name: &[u8]) -> Result<Bytes> {
    let reader = directory.open(name).await?;
    let data = reader.read_at(0, 1 << 20).await?;
    assert_eq!(data.len() as u64, reader.blob().length);
    Ok(data)
}

/// Two clients with faults everywhere. Every interrupted change either
/// happened or did not.
#[test]
fn random_blob_operations_match_a_map() {
    for seed in 0..60 {
        run(async {
            let cluster = Cluster::new(seed).await;
            let clients = [cluster.client(), cluster.client()];
            let user = root();
            let made = clients[0].make_blob_directory(&user, at("b"), 0o755, None);
            let id = made.await.unwrap().id;
            let views = [
                blobs(&clients[0], &root(), "b").await,
                blobs(&clients[1], &root(), "b").await,
            ];
            cluster.data.0.fail.store(60, Ordering::Relaxed);
            let calls = cluster.meta.calls.load(Ordering::Relaxed);
            let mut rng = Rng(seed);
            let mut model = std::collections::BTreeMap::<Vec<u8>, Bytes>::new();
            for step in 0..150 {
                let view = &views[rng.below(2) as usize];
                let name = format!("n{}", rng.below(12)).into_bytes();
                match rng.below(6) {
                    0 | 1 => {
                        let len = [10, 900, 957, 2000, 5000][rng.below(5) as usize];
                        let data = pattern(len + rng.below(3) as usize, seed * 1000 + step);
                        let mode = [PutMode::Create, PutMode::Replace][rng.below(2) as usize];
                        match view.put(&name, data.clone(), mode).await {
                            Ok(blob) => {
                                assert!(mode == PutMode::Replace || !model.contains_key(&name));
                                assert_eq!(blob.length, data.len() as u64);
                                model.insert(name, data);
                            }
                            Err(error) if error.code() == StatusCode::AlreadyExists => {
                                assert!(mode == PutMode::Create && model.contains_key(&name));
                            }
                            Err(error) => {
                                assert_eq!(error.code(), StatusCode::TimedOut);
                                let found = view.stat(&name).await.unwrap();
                                if found.is_some() {
                                    let found = whole(view, &name).await.unwrap();
                                    assert!(found == data || model.get(&name) == Some(&found));
                                    model.insert(name, found);
                                } else {
                                    assert!(!model.contains_key(&name));
                                }
                            }
                        }
                    }
                    2 => match view.remove(&name).await {
                        Ok(()) => assert!(model.remove(&name).is_some()),
                        Err(error) if error.code() == StatusCode::NotFound => {
                            assert!(!model.contains_key(&name));
                        }
                        Err(error) => {
                            assert_eq!(error.code(), StatusCode::TimedOut);
                            assert!(view.stat(&name).await.unwrap().is_some());
                        }
                    },
                    3 => {
                        let limit = 1 + rng.below(5) as usize;
                        let (mut after, mut names) = (Bytes::new(), Vec::new());
                        loop {
                            let page = view.list(&after, limit).await.unwrap();
                            assert!(page.entries.len() <= limit);
                            for (name, blob) in &page.entries {
                                assert_eq!(blob.length, model[&name[..]].len() as u64);
                                names.push(name.to_vec());
                            }
                            match page.entries.last() {
                                Some((name, _)) if page.more => after = name.clone(),
                                _ => break,
                            }
                        }
                        assert!(names.iter().eq(model.keys()));
                    }
                    _ => match model.get(&name) {
                        None => assert_eq!(code(view.open(&name).await), StatusCode::NotFound),
                        Some(data) => {
                            let reader = view.open(&name).await.unwrap();
                            let from = rng.below(data.len() as u64 + 1) as usize;
                            let to = data.len().min(from + rng.below(3000) as usize);
                            let found = reader.read_at(from as u64, to - from).await.unwrap();
                            assert_eq!(found, data.slice(from..to));
                        }
                    },
                }
            }
            // The metadata service had no part in any of this.
            assert_eq!(cluster.meta.calls.load(Ordering::Relaxed), calls);

            // Removing the directory leaves nothing, orphans included.
            cluster.data.heal();
            let fs = &clients[0];
            if !model.is_empty() {
                let kept = fs.remove(&root(), at("b"), RemoveKind::Any).await;
                assert_eq!(code(kept), StatusCode::NotEmpty);
            }
            fs.remove(&root(), at("b"), RemoveKind::Recursive)
                .await
                .unwrap();
            cluster.later(HOUR);
            cluster.meta.store.collect().await.unwrap();
            assert_eq!(cluster.data.live(), 0, "directory {id:?}");
        });
    }
}

#[test]
fn a_blob_reader_sees_one_version_or_fails() {
    for seed in 0..40 {
        run(async {
            let cluster = Cluster::new(seed).await;
            let fs = cluster.client();
            fs.make_blob_directory(&root(), at("b"), 0o755, None)
                .await
                .unwrap();
            let view = blobs(&fs, &root(), "b").await;
            view.put(b"x", pattern(4000, 0), PutMode::Create)
                .await
                .unwrap();
            let write = async |n: u64| {
                for step in 0..10 {
                    let data = pattern(3000 + n as usize * 700, n * 100 + step);
                    view.put(b"x", data, PutMode::Replace).await.unwrap();
                }
            };
            let read = async || {
                let mut good = 0;
                for _ in 0..30 {
                    match whole(&view, b"x").await {
                        Ok(data) => {
                            let versions = (0..10)
                                .flat_map(|step| (1..=2).map(move |n| (n, step)))
                                .map(|(n, step)| pattern(3000 + n as usize * 700, n * 100 + step));
                            let first = pattern(4000, 0);
                            assert!(data == first || versions.into_iter().any(|v| v == data));
                            good += 1;
                        }
                        Err(error) => assert_eq!(error.code(), StatusCode::VersionMismatch),
                    }
                }
                assert!(good > 0);
            };
            tokio::join!(write(1), write(2), read(), read());
            // Replaced and defeated versions are gone.
            let parts = whole(&view, b"x").await.unwrap().len() - (CHUNK as usize - 44);
            assert_eq!(
                cluster.data.live(),
                1 + parts.div_ceil(CHUNK as usize),
                "{seed}"
            );
        });
    }
}

#[test]
fn a_blob_is_written_in_any_order() {
    run(async {
        let cluster = Cluster::new(5).await;
        let fs = cluster.client();
        fs.make_blob_directory(&root(), at("b"), 0o750, None)
            .await
            .unwrap();
        let view = blobs(&fs, &root(), "b").await;
        for seed in 0..60 {
            let mut rng = Rng(seed);
            let mut writer = view.begin(b"x", PutMode::Create).await.unwrap();
            let mut model = Vec::new();
            for step in 0..8 {
                let offset = rng.below(6000) as usize;
                if rng.below(4) == 0 {
                    writer.set_length(offset as u64).await.unwrap();
                    model.resize(offset, 0);
                    continue;
                }
                let data = pattern(1 + rng.below(2500) as usize, seed * 10 + step);
                writer.write_at(offset as u64, data.clone()).await.unwrap();
                model.resize(model.len().max(offset + data.len()), 0);
                model[offset..offset + data.len()].copy_from_slice(&data);
            }
            assert_eq!(code(view.open(b"x").await), StatusCode::NotFound);
            writer.commit().await.unwrap();
            assert_eq!(whole(&view, b"x").await.unwrap(), model, "{seed}");
            view.remove(b"x").await.unwrap();
            assert_eq!(cluster.data.live(), 0, "{seed}");
        }
        let mut writer = view.begin(b"x", PutMode::Create).await.unwrap();
        writer.write_at(3000, pattern(3000, 1)).await.unwrap();
        assert!(cluster.data.live() > 0);
        writer.abort().await.unwrap();
        assert_eq!(cluster.data.live(), 0);

        let stranger = UserInfo {
            uid: Uid(7),
            ..root()
        };
        fs.set_attributes(&root(), at("b"), true, |change| change.mode = Some(0o755))
            .await
            .unwrap();
        let other = blobs(&fs, &stranger, "b").await;
        assert!(other.list(b"", 10).await.unwrap().entries.is_empty());
        let refused = other.put(b"y", Bytes::new(), PutMode::Create).await;
        assert_eq!(code(refused), StatusCode::PermissionDenied);
        for name in [&b""[..], b".", b"..", b"a/b", b"a\0"] {
            let refused = view.put(name, Bytes::new(), PutMode::Create).await;
            assert_eq!(code(refused), StatusCode::InvalidArgument);
        }
        let number = view.inode_number(b"x");
        assert!(number >> 63 == 1 && number == other.inode_number(b"x"));
        assert_ne!(number, view.inode_number(b"y"));
    });
}

/// Each write crosses chunks, which arrive in any order.
#[test]
fn a_reader_of_a_growing_file_sees_no_gap() {
    for seed in 0..60 {
        run(async {
            let cluster = Cluster::new(seed).await;
            let fs = cluster.client();
            let both = OpenOptions::new(Access::ReadWrite).create(0o644);
            let writer = fs.open(&root(), at("f"), both).await.unwrap();
            let only = OpenOptions::new(Access::Read);
            let reader = fs.open(&root(), at("f"), only).await.unwrap();
            let done = std::cell::Cell::new(false);
            let write = async {
                for n in 0..20 {
                    let data = Bytes::from(vec![b'a' + n as u8; 2700]);
                    writer.write_at(n * 2700, data).await.unwrap();
                    if n % 5 == 4 {
                        writer.sync_lazy().await.unwrap();
                    }
                }
                done.set(true);
            };
            let read = async |file: &File<Meta, Flaky>| {
                let mut last = 0;
                while !done.get() {
                    let data = file.read_at(0, 1 << 20).await.unwrap();
                    let gap = data.iter().position(|&byte| byte == 0);
                    assert_eq!(gap, None, "seed {seed}, {} bytes", data.len());
                    assert!(data.len() >= last, "seed {seed}");
                    last = data.len();
                    tokio::task::yield_now().await;
                }
            };
            tokio::join!(write, read(&reader), read(&writer));
            assert_eq!(reader.read_at(0, 1 << 20).await.unwrap().len(), 20 * 2700);
        });
    }
}

#[test]
fn many_reads_at_once_are_ordinary_reads() {
    for seed in 0..40 {
        run(async {
            let cluster = Cluster::new(seed).await;
            let (fs, other) = (cluster.client(), cluster.client());
            let mut rng = Rng(seed + 1);
            let both = OpenOptions::new(Access::ReadWrite).create(0o644);
            let mut files = Vec::new();
            for name in ["a", "b", "c"] {
                let file = fs.open(&root(), at(name), both.clone()).await.unwrap();
                // Holes stay between the writes.
                for _ in 0..4 {
                    let data = pattern(rng.below(3000) as usize, seed + 9);
                    file.write_at(rng.below(9000), data).await.unwrap();
                }
                files.push(file);
            }
            files[1].sync().await.unwrap();
            let only = OpenOptions::new(Access::Read);
            files.push(other.open(&root(), at("b"), only).await.unwrap());
            let only = OpenOptions::new(Access::Write);
            files.push(fs.open(&root(), at("a"), only).await.unwrap());

            let mut reads = Vec::new();
            for _ in 0..rng.below(60) {
                reads.push(ReadAt {
                    file: &files[rng.below(files.len() as u64) as usize],
                    offset: rng.below(13_000),
                    len: rng.below(4) as usize * rng.below(1500) as usize,
                });
            }
            let answers = fs.read_many(&reads).await;
            assert_eq!(answers.len(), reads.len());
            for (read, answer) in reads.iter().zip(answers) {
                let expected = read.file.read_at(read.offset, read.len).await;
                match expected {
                    Ok(data) => assert_eq!(answer.unwrap(), data, "seed {seed}"),
                    Err(error) => assert_eq!(code(answer), error.code()),
                }
            }
        });
    }
}

#[test]
fn trash_can_be_brought_back_until_it_is_over() {
    run(async {
        let cluster = Cluster::new(1).await;
        let fs = cluster.client();
        let ann = UserInfo {
            uid: Uid(7),
            gid: Gid(8),
            groups: vec![],
        };
        let week = Duration::from_secs(7 * 86_400);
        let missing = fs.trash("ann", at("ann/a"), week).await;
        assert_eq!(code(missing), StatusCode::NotFound);
        assert!(fs.empty_trash(&root()).await.unwrap().removed.is_empty());
        assert!(fs.make_trash(&root(), "root", &root()).await.is_err());
        assert!(fs.make_trash(&root(), "../x", &ann).await.is_err());
        fs.make_trash(&root(), "ann", &ann).await.unwrap();

        let directory = async |user: &UserInfo, path: &str| {
            fs.make_directory(user, at(path), 0o755, true, None)
                .await
                .unwrap()
        };
        directory(&root(), "ann").await;
        fs.set_attributes(&root(), at("ann"), true, |change| {
            change.uid = Some(ann.uid)
        })
        .await
        .unwrap();
        // The same name twice in one bucket.
        let mut places = Vec::new();
        for n in 0..2 {
            directory(&ann, "ann/a/b").await;
            let file = fs
                .open(&ann, at("ann/a/f"), RW.create(0o644))
                .await
                .unwrap();
            file.write_at(0, Bytes::from(vec![n; 10])).await.unwrap();
            file.close().await.unwrap();
            places.push(fs.trash("ann", at("ann/a/"), week).await.unwrap());
        }
        assert_ne!(places[0], places[1]);
        assert!(places[0].starts_with(b"/trash/ann/7d-") && places[0].ends_with(b"/a"));
        let gone = fs.stat(&ann, at("ann/a"), false).await;
        assert_eq!(code(gone), StatusCode::NotFound);
        let from = PathAt::root(places[1].clone());
        fs.rename(&ann, from, at("ann/back"), RenameKind::NoReplace)
            .await
            .unwrap();
        let only = OpenOptions::new(Access::Read);
        let file = fs.open(&ann, at("ann/back/f"), only).await.unwrap();
        assert_eq!(file.read_at(0, 100).await.unwrap(), vec![1; 10]);

        // A link goes, and not what it points to.
        fs.make_symlink(&ann, at("ann/link"), "back").await.unwrap();
        fs.trash("ann", at("ann/link"), week).await.unwrap();
        fs.stat(&ann, at("ann/back/f"), true).await.unwrap();

        // Neither what belongs to others nor the trash itself.
        directory(&root(), "ann/theirs/x").await;
        let denied = fs.trash("ann", at("ann/theirs"), week).await;
        assert_eq!(code(denied), StatusCode::PermissionDenied);
        for path in ["trash", "trash/ann", "ann/../trash/ann", "/", "ann/.."] {
            let refused = fs.trash("ann", at(path), week).await;
            assert_eq!(code(refused), StatusCode::InvalidArgument, "{path}");
        }

        let old = "1d-20240801_1200-20240801_1300";
        let later = "1d-99980801_1200-99980801_1300";
        for name in [old, later, "invalid-name"] {
            directory(&ann, &format!("trash/ann/{name}/data/x")).await;
        }
        fs.open(&ann, at(&format!("trash/ann/{later}-x")), RW.create(0o644))
            .await
            .unwrap();
        // Someone else's files in an old bucket stop only that bucket.
        let stuck = "1h-20240801_1200-20240801_1300";
        directory(&ann, &format!("trash/ann/{stuck}")).await;
        directory(&root(), &format!("trash/ann/{stuck}/theirs/x")).await;
        directory(&root(), &format!("trash/gc-orphans/{old}")).await;
        let done = fs.empty_trash(&root()).await.unwrap();
        assert_eq!(done.removed, [format!("/trash/ann/{old}")]);
        assert_eq!(done.failed.len(), 1);
        assert_eq!(done.failed[0].0, format!("/trash/ann/{stuck}"));
        for name in [later, "invalid-name"] {
            let kept = at(&format!("trash/ann/{name}/data/x"));
            fs.stat(&root(), kept, false).await.unwrap();
        }
        let kept = PathAt::root(places[0].clone());
        fs.stat(&ann, kept, false).await.unwrap();
        let orphans = at(&format!("trash/gc-orphans/{old}"));
        fs.stat(&root(), orphans, false).await.unwrap();
    });
}
