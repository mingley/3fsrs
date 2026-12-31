use std::collections::BTreeMap;
use std::sync::atomic::AtomicI64;

use threefs_core::{ClientId, Gid, Uid};
use threefs_proto::services::*;

use super::*;
use crate::PartitionedKv;

const SECOND: i64 = 1_000_000;
const TABLE: ChainTableId = ChainTableId(1);

#[derive(Clone, Default)]
struct TestClock(Arc<AtomicI64>);

impl TestClock {
    fn sleep(&self, seconds: i64) {
        self.0.fetch_add(seconds * SECOND, Ordering::Relaxed);
    }
}

impl WallClock for TestClock {
    fn now_micros(&self) -> i64 {
        // Every look at the clock takes a microsecond.
        1_000 * SECOND + self.0.fetch_add(1, Ordering::Relaxed)
    }
}

/// Lengths of the files that have chunks.
#[derive(Clone, Default)]
struct Disk {
    files: Arc<Mutex<BTreeMap<InodeId, u64>>>,
    down: Arc<std::sync::atomic::AtomicBool>,
    /// Removals in progress, and the most at any time.
    removing: Arc<Mutex<(usize, usize)>>,
}

impl Disk {
    fn write(&self, file: InodeId, end: u64) {
        let mut files = self.files.lock().unwrap();
        let length = files.entry(file).or_default();
        *length = end.max(*length);
    }

    fn cut(&self, file: InodeId, end: u64) {
        self.files.lock().unwrap().insert(file, end);
    }

    fn count(&self) -> usize {
        self.files.lock().unwrap().len()
    }

    fn check(&self) -> Result<()> {
        if self.down.load(Ordering::Relaxed) {
            return Err(error(StatusCode::Unavailable, "disk is down"));
        }
        Ok(())
    }
}

impl FileStorage for Disk {
    async fn length(&self, file: &Inode) -> Result<u64> {
        self.check()?;
        Ok(self
            .files
            .lock()
            .unwrap()
            .get(&file.id)
            .copied()
            .unwrap_or(0))
    }

    async fn remove(&self, file: &Inode) -> Result<()> {
        self.check()?;
        {
            let mut removing = self.removing.lock().unwrap();
            removing.0 += 1;
            removing.1 = removing.1.max(removing.0);
        }
        tokio::task::yield_now().await;
        self.removing.lock().unwrap().0 -= 1;
        self.files.lock().unwrap().remove(&file.id);
        Ok(())
    }

    /// The length of a file with the directory's ID stands for its contents.
    async fn holds_blobs(&self, directory: &Inode) -> Result<bool> {
        Ok(self.length(directory).await? > 0)
    }

    async fn stats(&self) -> Result<FilesystemStats> {
        Ok(FilesystemStats {
            capacity_bytes: 100,
            free_bytes: 40,
        })
    }
}

type Store = MetaStore<PartitionedKv, Disk>;

struct Fixture {
    store: Store,
    kv: PartitionedKv,
    disk: Disk,
    clock: TestClock,
}

async fn attach(kv: PartitionedKv, disk: Disk, clock: TestClock) -> Store {
    let chains = FixedChains {
        table: TABLE,
        version: ChainTableVersion(3),
        chains: 16,
    };
    let layout = Layout::template(TABLE, 1024, 8);
    MetaStore::open(kv, disk, chains, clock, layout, StoreOptions::default())
        .await
        .unwrap()
}

async fn fixture() -> Fixture {
    let kv = PartitionedKv::in_memory(16).unwrap();
    let (disk, clock) = (Disk::default(), TestClock::default());
    let store = attach(kv.clone(), disk.clone(), clock.clone()).await;
    let open = SetAttributes {
        mode: Some(0o777),
        ..attributes(&root(), "/")
    };
    store.set_attributes(open).await.unwrap();
    Fixture {
        store,
        kv,
        disk,
        clock,
    }
}

fn caller(uid: u32) -> Caller {
    Caller {
        uid: Uid(uid),
        gid: Gid(uid),
        groups: vec![],
        client: ClientId(7),
        request: 0,
    }
}

fn root() -> Caller {
    caller(0)
}

fn retried(mut caller: Caller, request: u128) -> Caller {
    caller.request = request;
    caller
}

fn at(path: &str) -> PathAt {
    PathAt::root(path.to_owned())
}

fn attributes(caller: &Caller, path: &str) -> SetAttributes {
    SetAttributes {
        caller: caller.clone(),
        path: at(path),
        follow: true,
        uid: None,
        gid: None,
        mode: None,
        iflags: None,
        accessed: None,
        modified: None,
        layout: None,
    }
}

fn creation(caller: &Caller, path: &str, session: Option<u128>) -> CreateFile {
    CreateFile {
        caller: caller.clone(),
        path: at(path),
        mode: 0o644,
        access: if session.is_some() {
            Access::ReadWrite
        } else {
            Access::Read
        },
        exclusive: false,
        truncate: false,
        layout: None,
        session,
    }
}

fn opening(caller: &Caller, path: &str, session: Option<u128>) -> OpenFile {
    let CreateFile {
        caller,
        path,
        access,
        ..
    } = creation(caller, path, session);
    OpenFile {
        caller,
        path,
        access,
        truncate: false,
        directory: false,
        session,
    }
}

fn syncing(inode: InodeId, session: u128) -> SyncFile {
    SyncFile {
        caller: root(),
        inode,
        session: Some(session),
        written: None,
        truncated: None,
        accessed: None,
        modified: None,
        lazy: false,
    }
}

fn closing(inode: InodeId, session: u128, written: Option<VersionedLength>) -> CloseFile {
    CloseFile {
        caller: root(),
        inode,
        session: Some(session),
        written,
        accessed: None,
        modified: None,
    }
}

fn length(length: u64, truncate_version: u64) -> Option<VersionedLength> {
    Some(VersionedLength {
        length,
        truncate_version,
    })
}

fn renaming(caller: &Caller, from: &str, to: &str, kind: RenameKind) -> RenameEntry {
    RenameEntry {
        caller: caller.clone(),
        from: at(from),
        to: at(to),
        kind,
        expected: None,
    }
}

#[track_caller]
fn fails<T: std::fmt::Debug>(result: Result<T>, code: StatusCode) {
    assert_eq!(result.unwrap_err().code(), code);
}

impl Fixture {
    async fn touch(&self, path: &str) -> Inode {
        self.touch_as(&root(), path).await.unwrap()
    }

    async fn touch_as(&self, caller: &Caller, path: &str) -> Result<Inode> {
        let mut request = creation(caller, path, None);
        request.exclusive = true;
        Ok(self.store.create_file(request).await?.inode)
    }

    async fn mkdir(&self, path: &str) -> Inode {
        self.mkdir_as(&root(), path, 0o755).await.unwrap()
    }

    async fn mkdir_as(&self, caller: &Caller, path: &str, mode: u32) -> Result<Inode> {
        self.store
            .make_directory(MakeDirectory {
                caller: caller.clone(),
                path: at(path),
                mode,
                recursive: false,
                layout: None,
                blobs: false,
            })
            .await
    }

    async fn symlink(&self, target: &str, path: &str) {
        let request = MakeSymlink {
            caller: root(),
            path: at(path),
            target: target.to_owned().into(),
        };
        self.store.make_symlink(request).await.unwrap();
    }

    async fn link(&self, existing: &str, path: &str) -> Result<Inode> {
        self.store
            .make_link(MakeLink {
                caller: root(),
                existing: at(existing),
                follow: false,
                path: at(path),
            })
            .await
    }

    async fn stat(&self, path: &str) -> Result<Inode> {
        self.stat_as(&root(), path, true).await
    }

    async fn stat_as(&self, caller: &Caller, path: &str, follow: bool) -> Result<Inode> {
        self.store
            .stat_path(StatPath {
                caller: caller.clone(),
                path: at(path),
                follow,
            })
            .await
    }

    async fn remove(&self, path: &str, kind: RemoveKind) -> Result<()> {
        self.remove_as(&root(), path, kind).await
    }

    async fn remove_as(&self, caller: &Caller, path: &str, kind: RemoveKind) -> Result<()> {
        self.store
            .remove_entry(RemoveEntry {
                caller: caller.clone(),
                path: at(path),
                kind,
                expected: None,
            })
            .await
            .map(|_| ())
    }

    async fn rename(&self, from: &str, to: &str) -> Result<Inode> {
        self.store
            .rename_entry(renaming(&root(), from, to, RenameKind::Replace))
            .await
    }

    async fn list(&self, path: &str) -> Vec<String> {
        let page = self.page(path, "", 0, false).await.unwrap();
        assert!(!page.more);
        names(&page)
    }

    async fn page(
        &self,
        path: &str,
        after: &str,
        limit: u32,
        attributes: bool,
    ) -> Result<DirectoryPage> {
        self.store
            .list_directory(ListDirectory {
                caller: root(),
                path: at(path),
                after: after.to_owned().into(),
                limit,
                attributes,
            })
            .await
    }

    async fn collect(&self) -> Collected {
        let done = self.store.collect().await.unwrap();
        assert_eq!(done.error, None);
        done
    }

    /// Keys in the KV store, apart from the format, ID counter and root.
    async fn keys(&self) -> usize {
        let mut txn = self.kv.begin().await.unwrap();
        let all = txn.scan(&[0]..&[0xff; 32], 100_000).await.unwrap();
        all.len()
            - 3
            - usize::from(
                all.iter()
                    .any(|(key, _)| key[..] == keys::times(ROOT_INODE)),
            )
    }
}

fn names(page: &DirectoryPage) -> Vec<String> {
    page.entries
        .iter()
        .map(|entry| String::from_utf8(entry.name.to_vec()).unwrap())
        .collect()
}

#[tokio::test]
async fn names_resolve_like_posix() {
    let f = fixture().await;
    let dir = f.mkdir("/a").await;
    f.mkdir("/a/b").await;
    let file = f.touch("/a/b/file").await;
    for path in [
        "/a/b/file",
        "a//b/./file",
        "/../a/b/../b/file",
        "/a/b/../../a/b/file",
    ] {
        assert_eq!(f.stat(path).await.unwrap().id, file.id, "{path}");
    }
    f.symlink("b/file", "/a/near").await;
    f.symlink("/a/near", "/far").await;
    f.symlink("a/", "/dir").await;
    f.symlink("loop", "/loop").await;
    f.symlink("nowhere", "/dangling").await;
    assert_eq!(f.stat("/far").await.unwrap().id, file.id);
    assert_eq!(f.stat("/dir/b/file").await.unwrap().id, file.id);
    assert_eq!(f.stat("/dir").await.unwrap().id, dir.id);
    let link = f.stat_as(&root(), "/dir", false).await.unwrap();
    assert_eq!(link.data, InodeData::Symlink("a/".into()));
    fails(f.stat("/loop").await, StatusCode::TooManySymlinks);
    fails(f.stat("/dangling").await, StatusCode::NotFound);
    fails(f.stat("/a/none/file").await, StatusCode::NotFound);
    fails(f.stat("/a/b/file/").await, StatusCode::NotDirectory);
    fails(f.stat("/a/b/file/x").await, StatusCode::NotDirectory);
    fails(f.stat("/a/b/file/..").await, StatusCode::NotDirectory);
    let long = "n".repeat(MAX_NAME + 1);
    fails(f.stat(&long).await, StatusCode::NameTooLong);
    fails(
        f.stat(&"a/".repeat(MAX_PATH)).await,
        StatusCode::NameTooLong,
    );
    fails(f.stat("/a\0").await, StatusCode::InvalidArgument);
    // Creating through a dangling link creates its target.
    let made = f
        .store
        .create_file(creation(&root(), "/dangling", None))
        .await
        .unwrap();
    assert!(made.created);
    assert_eq!(f.stat("/nowhere").await.unwrap().id, made.inode.id);

    let real = async |path: &str| {
        let request = RealPath {
            caller: root(),
            path: at(path),
        };
        f.store.real_path(request).await.map(|path| path.path)
    };
    assert_eq!(real("/far").await.unwrap(), "/a/b/file");
    assert_eq!(real("/dir/b/..").await.unwrap(), "/a");
    assert_eq!(real("/").await.unwrap(), "/");
    fails(real("/none").await, StatusCode::NotFound);
}

#[tokio::test]
async fn creation_reports_existing_names_and_inherits() {
    let f = fixture().await;
    let layout = Layout::template(TABLE, 4096, 2);
    let set = SetAttributes {
        mode: Some(0o2777),
        gid: Some(Gid(50)),
        layout: Some(layout),
        ..attributes(&root(), "/shared")
    };
    f.mkdir("/shared").await;
    f.store.set_attributes(set).await.unwrap();
    let file = f.touch_as(&caller(9), "/shared/f").await.unwrap();
    assert_eq!((file.acl.uid, file.acl.gid), (Uid(9), Gid(50)));
    let data = file.file().unwrap();
    assert_eq!((data.layout.chunk_size, data.layout.stripe_size), (4096, 2));
    assert_eq!(data.layout.table_version, ChainTableVersion(3));
    data.layout.validate_file().unwrap();
    let sub = f.mkdir_as(&caller(9), "/shared/d", 0o700).await.unwrap();
    assert_eq!((sub.acl.gid, sub.acl.mode), (Gid(50), 0o2700));

    fails(
        f.touch_as(&root(), "/shared/f").await,
        StatusCode::AlreadyExists,
    );
    fails(
        f.mkdir_as(&root(), "/shared/f", 0o755).await,
        StatusCode::AlreadyExists,
    );
    fails(
        f.mkdir_as(&root(), "/", 0o755).await,
        StatusCode::AlreadyExists,
    );
    fails(f.touch_as(&root(), "/new/").await, StatusCode::IsDirectory);
    fails(
        f.mkdir_as(&root(), "/no/dir", 0o755).await,
        StatusCode::NotFound,
    );
    let again = f
        .store
        .create_file(creation(&root(), "/shared/f", None))
        .await
        .unwrap();
    assert!(!again.created);
    assert_eq!(again.inode.id, file.id);

    let mut deep = MakeDirectory {
        caller: root(),
        path: at("/x/y//z/"),
        mode: 0o755,
        recursive: true,
        layout: None,
        blobs: false,
    };
    let made = f.store.make_directory(deep.clone()).await.unwrap();
    assert_eq!(f.stat("/x/y/z").await.unwrap().id, made.id);
    fails(
        f.store.make_directory(deep.clone()).await,
        StatusCode::AlreadyExists,
    );
    deep.path = at("/x/y/other");
    f.store.make_directory(deep).await.unwrap();
    assert_eq!(f.list("/x/y").await, ["other", "z"]);

    let mut large = creation(&root(), "/large", None);
    large.layout = Some(Layout::template(TABLE, MAX_CHUNK + 1, 1));
    fails(
        f.store.create_file(large).await,
        StatusCode::InvalidArgument,
    );
    let fifo = MakeSpecial {
        caller: root(),
        path: at("/fifo"),
        mode: 0o600,
        kind: SpecialKind::Fifo,
    };
    assert_eq!(
        f.store.make_special(fifo).await.unwrap().kind(),
        EntryKind::Fifo
    );
    fails(
        f.store.open_file(opening(&root(), "/fifo", None)).await,
        StatusCode::NotFile,
    );
}

#[tokio::test]
async fn permissions_follow_posix() {
    let f = fixture().await;
    let (alice, bob) = (caller(1), caller(2));
    f.mkdir_as(&alice, "/home", 0o711).await.unwrap();
    f.touch_as(&alice, "/home/file").await.unwrap();
    let denied = StatusCode::PermissionDenied;
    f.stat_as(&bob, "/home/file", true).await.unwrap();
    fails(f.touch_as(&bob, "/home/new").await, denied);
    fails(
        f.remove_as(&bob, "/home/file", RemoveKind::File).await,
        denied,
    );
    fails(
        f.store
            .open_file(opening(&bob, "/home/file", Some(1)))
            .await,
        denied,
    );
    f.store
        .open_file(opening(&bob, "/home/file", None))
        .await
        .unwrap();
    let list = |caller: &Caller| ListDirectory {
        caller: caller.clone(),
        path: at("/home"),
        after: Bytes::new(),
        limit: 0,
        attributes: false,
    };
    fails(f.store.list_directory(list(&bob)).await, denied);
    f.store.list_directory(list(&alice)).await.unwrap();

    let set = async |caller: &Caller, change: fn(&mut SetAttributes)| {
        let mut request = attributes(caller, "/home/file");
        change(&mut request);
        f.store.set_attributes(request).await
    };
    fails(set(&bob, |r| r.mode = Some(0o777)).await, denied);
    fails(set(&alice, |r| r.uid = Some(Uid(2))).await, denied);
    fails(set(&alice, |r| r.gid = Some(Gid(2))).await, denied);
    fails(
        set(&bob, |r| r.modified = Some(SetTime::At(5))).await,
        denied,
    );
    fails(set(&bob, |r| r.modified = Some(SetTime::Now)).await, denied);
    fails(set(&alice, |r| r.iflags = Some(IMMUTABLE)).await, denied);
    fails(
        set(&alice, |r| r.mode = Some(0o10_000)).await,
        StatusCode::InvalidArgument,
    );
    fails(
        set(&alice, |r| r.layout = Some(Layout::template(TABLE, 1, 1))).await,
        StatusCode::NotDirectory,
    );
    let changed = set(&alice, |r| {
        r.mode = Some(0o4777);
        r.modified = Some(SetTime::At(5));
    })
    .await
    .unwrap();
    assert_eq!((changed.acl.mode, changed.modified), (0o4777, 5));
    // Another user's write access takes the set-user-ID bit away.
    let open = f
        .store
        .open_file(opening(&bob, "/home/file", Some(1)))
        .await
        .unwrap();
    assert_eq!(open.inode.acl.mode, 0o777);
    set(&root(), |r| r.mode = Some(0o6755)).await.unwrap();
    let owned = set(&root(), |r| r.uid = Some(Uid(2))).await.unwrap();
    assert_eq!(owned.acl.mode, 0o755);

    set(&root(), |r| r.iflags = Some(IMMUTABLE)).await.unwrap();
    fails(set(&root(), |r| r.mode = Some(0)).await, denied);
    fails(
        f.store
            .open_file(opening(&root(), "/home/file", Some(2)))
            .await,
        denied,
    );
    fails(f.remove("/home/file", RemoveKind::File).await, denied);
    fails(f.rename("/home/file", "/home/moved").await, denied);
    fails(f.link("/home/file", "/home/link").await, denied);

    // In a sticky directory only owners remove names.
    f.mkdir_as(&root(), "/tmp", 0o1777).await.unwrap();
    f.touch_as(&alice, "/tmp/a").await.unwrap();
    f.touch_as(&bob, "/tmp/b").await.unwrap();
    fails(f.remove_as(&bob, "/tmp/a", RemoveKind::File).await, denied);
    let steal = renaming(&bob, "/tmp/b", "/tmp/a", RenameKind::Replace);
    fails(f.store.rename_entry(steal).await, denied);
    f.remove_as(&alice, "/tmp/a", RemoveKind::File)
        .await
        .unwrap();
}

#[tokio::test]
async fn directory_times_and_listings_follow_entries() {
    let f = fixture().await;
    let made = f.mkdir("/d").await;
    f.clock.sleep(5);
    let file = f.touch("/d/m").await;
    let after = f.stat("/d").await.unwrap();
    assert!(after.modified >= made.modified + 5 * SECOND);
    assert_eq!(after.modified, file.modified);
    let set = SetAttributes {
        modified: Some(SetTime::At(1)),
        ..attributes(&root(), "/d")
    };
    assert_eq!(f.store.set_attributes(set).await.unwrap().modified, 1);
    assert_eq!(f.stat("/d").await.unwrap().modified, 1);

    for name in ["z", "a", "b\u{1}", "b"] {
        f.touch(&format!("/d/{name}")).await;
    }
    f.mkdir("/d/sub").await;
    f.touch("/d/sub/hidden").await;
    assert_eq!(f.list("/d").await, ["a", "b", "b\u{1}", "m", "sub", "z"]);
    let mut all = Vec::new();
    let mut last = String::new();
    loop {
        let page = f.page("/d", &last, 4, true).await.unwrap();
        for entry in &page.entries {
            let inode = entry.attributes.as_ref().unwrap();
            assert_eq!((inode.id, inode.kind()), (entry.inode, entry.kind));
        }
        all.extend(names(&page));
        last.clone_from(all.last().unwrap());
        if !page.more {
            break;
        }
    }
    assert_eq!(all, f.list("/d").await);
    fails(f.page("/d/m", "", 0, false).await, StatusCode::NotDirectory);
    let batch = StatInodes {
        inodes: vec![file.id, InodeId(12345), ROOT_INODE],
    };
    let batch = f.store.stat_inodes(batch).await.unwrap().inodes;
    assert_eq!(batch[0].as_ref().unwrap().id, file.id);
    assert_eq!(batch[1], None);
    assert_eq!(batch[2].as_ref(), Some(&f.stat("/").await.unwrap()));
}

#[tokio::test]
async fn rename_moves_replaces_and_swaps() {
    let f = fixture().await;
    f.mkdir("/a").await;
    f.mkdir("/b").await;
    f.mkdir("/a/dir").await;
    let one = f.touch("/a/one").await;
    let two = f.touch("/b/two").await;
    let moved = f.rename("/a/one", "/b/two").await.unwrap();
    assert_eq!(moved.id, one.id);
    assert_eq!(f.list("/b").await, ["two"]);
    assert_eq!(f.list("/a").await, ["dir"]);
    let gone = StatInodes {
        inodes: vec![two.id],
    };
    let gone = f.store.stat_inodes(gone).await.unwrap().inodes[0].clone();
    assert_eq!(gone.unwrap().links, 0);

    fails(
        f.rename("/a", "/a/dir/x").await,
        StatusCode::InvalidArgument,
    );
    fails(f.rename("/a", "/a/x").await, StatusCode::InvalidArgument);
    fails(f.rename("/a/dir", "/a").await, StatusCode::NotEmpty);
    fails(f.rename("/b/two", "/a").await, StatusCode::IsDirectory);
    fails(f.rename("/a", "/b/two").await, StatusCode::NotDirectory);
    fails(f.rename("/a", "/b").await, StatusCode::NotEmpty);
    fails(f.rename("/none", "/x").await, StatusCode::NotFound);
    fails(f.rename("/", "/x").await, StatusCode::InvalidArgument);

    let dir = f.rename("/a/dir", "/b/dir").await.unwrap();
    let data = dir.directory().unwrap();
    assert_eq!(data.name, "dir");
    assert_eq!(
        f.stat("/b/dir/..").await.unwrap().id,
        f.stat("/b").await.unwrap().id
    );
    // An empty directory gives way, and one name for itself is a no-op.
    f.rename("/b/dir", "/a").await.unwrap();
    assert_eq!(f.stat("/a").await.unwrap().id, dir.id);
    f.rename("/a", "/a").await.unwrap();
    f.link("/b/two", "/b/same").await.unwrap();
    f.rename("/b/two", "/b/same").await.unwrap();
    assert_eq!(f.list("/b").await, ["same", "two"]);

    let run = async |from: &str, to: &str, kind| {
        f.store
            .rename_entry(renaming(&root(), from, to, kind))
            .await
    };
    fails(
        run("/a", "/b/two", RenameKind::NoReplace).await,
        StatusCode::AlreadyExists,
    );
    fails(
        run("/a", "/none", RenameKind::Exchange).await,
        StatusCode::NotFound,
    );
    fails(
        run("/b/two", "/b", RenameKind::Exchange).await,
        StatusCode::InvalidArgument,
    );
}

#[tokio::test]
async fn exchange_swaps_a_file_and_a_directory() {
    let f = fixture().await;
    f.mkdir("/a").await;
    f.mkdir("/a/dir").await;
    f.touch("/a/dir/inside").await;
    let file = f.touch("/file").await;
    let swap = renaming(&root(), "/file", "/a/dir", RenameKind::Exchange);
    f.store.rename_entry(swap).await.unwrap();
    assert_eq!(f.stat("/a/dir").await.unwrap().id, file.id);
    assert_eq!(f.list("/file").await, ["inside"]);
    assert_eq!(f.stat("/file/..").await.unwrap().id, ROOT_INODE);
    let below = renaming(&root(), "/file/inside", "/file", RenameKind::Exchange);
    fails(
        f.store.rename_entry(below).await,
        StatusCode::InvalidArgument,
    );
}

#[tokio::test]
async fn removed_files_live_until_the_last_writer_closes() {
    let f = fixture().await;
    let file = f
        .store
        .create_file(creation(&root(), "/f", Some(1)))
        .await
        .unwrap()
        .inode;
    f.link("/f", "/g").await.unwrap();
    f.disk.write(file.id, 10);
    f.remove("/f", RemoveKind::File).await.unwrap();
    assert_eq!(f.stat("/g").await.unwrap().links, 1);
    f.remove("/g", RemoveKind::Any).await.unwrap();
    fails(f.stat("/g").await, StatusCode::NotFound);

    // Neither before the delay, nor while someone writes.
    assert_eq!(f.collect().await, Collected::default());
    f.clock.sleep(400);
    assert_eq!(f.collect().await.in_use, 1);
    let mut sync = syncing(file.id, 1);
    sync.written = length(10, 0);
    f.store.sync_file(sync).await.unwrap();
    let by_id = OpenFile {
        path: PathAt::inode(file.id),
        ..opening(&root(), "", None)
    };
    fails(f.store.open_file(by_id).await, StatusCode::NotFound);
    let close = closing(file.id, 1, length(10, 0));
    f.store.close_file(close.clone()).await.unwrap();
    f.store.close_file(close).await.unwrap();

    f.disk.down.store(true, Ordering::Relaxed);
    let failed = f.store.collect().await.unwrap();
    assert_eq!((failed.inodes, failed.failed), (0, 1));
    f.disk.down.store(false, Ordering::Relaxed);
    assert_eq!(f.collect().await.inodes, 1);
    assert_eq!((f.disk.count(), f.keys().await), (0, 0));
}

fn alive(client: u128, opened: Vec<InodeId>) -> KeepAlive {
    let client = ClientId(client);
    KeepAlive { client, opened }
}

#[tokio::test]
async fn removed_files_live_while_a_reader_reports_them() {
    let f = fixture().await;
    let file = f.touch("/f").await.id;
    f.disk.write(file, 10);
    f.remove("/f", RemoveKind::File).await.unwrap();
    for _ in 0..5 {
        f.clock.sleep(200);
        let lease = f.store.keep_alive(alive(2, vec![file])).await.unwrap();
        assert_eq!(lease.opened_micros, 300_000_000);
        // Another client without the file does not end the protection.
        f.store.keep_alive(alive(3, vec![])).await.unwrap();
        assert_eq!(f.collect().await.inodes, 0);
    }
    // A new server does not know who reads, and waits for reports.
    f.clock.sleep(400);
    f.store.await_reports();
    assert_eq!(f.collect().await.in_use, 1);
    f.clock.sleep(200);
    f.store.keep_alive(alive(2, vec![file])).await.unwrap();
    f.clock.sleep(200);
    assert_eq!(f.collect().await.in_use, 1);
    assert_eq!(f.disk.count(), 1);
    f.clock.sleep(200);
    assert_eq!(f.collect().await.inodes, 1);
    assert_eq!(f.disk.count(), 0);

    let many = vec![file; MAX_OPENED + 1];
    let refused = f.store.keep_alive(alive(2, many)).await;
    fails(refused, StatusCode::InvalidArgument);
}

#[tokio::test]
async fn a_migration_ends_once_and_never_reuses_a_version() {
    let f = fixture().await;
    let file = f.touch("/f").await.id;
    let start = async |user: Caller| {
        let layout = Layout::template(TABLE, 4096, 2);
        let request = StartMigration {
            caller: user,
            inode: file,
            layout,
        };
        let started = f.store.start_migration(request).await;
        started.map(|started| started.target.version)
    };
    let step = async |version, step| {
        let request = StepMigration {
            caller: root(),
            inode: file,
            version,
            step,
        };
        let inode = f.store.step_migration(request).await?;
        Ok(inode.file().unwrap().layout.version)
    };
    let stranger = Caller {
        uid: Uid(77),
        ..root()
    };
    fails(start(stranger).await, StatusCode::PermissionDenied);
    assert_eq!(start(root()).await.unwrap(), 1);
    assert_eq!(step(1, MigrationStep::Check).await.unwrap(), 0);
    // A second client takes over from the first.
    assert_eq!(start(root()).await.unwrap(), 2);
    for late in [MigrationStep::Check, MigrationStep::Commit] {
        fails(step(1, late).await, StatusCode::VersionMismatch);
    }
    assert_eq!(step(1, MigrationStep::Cancel).await.unwrap(), 0);
    for _ in 0..2 {
        assert_eq!(step(2, MigrationStep::Commit).await.unwrap(), 2);
    }
    let late = step(2, MigrationStep::Cancel).await;
    fails(late, StatusCode::VersionMismatch);

    // A new session ends the next one, and is in the way of another.
    assert_eq!(start(root()).await.unwrap(), 3);
    let open = opening(&root(), "/f", Some(1));
    f.store.open_file(open).await.unwrap();
    let late = step(3, MigrationStep::Commit).await;
    fails(late, StatusCode::VersionMismatch);
    fails(start(root()).await, StatusCode::LockHeld);
    f.store.close_file(closing(file, 1, None)).await.unwrap();
    assert_eq!(start(root()).await.unwrap(), 4);

    f.remove("/f", RemoveKind::File).await.unwrap();
    let late = step(4, MigrationStep::Commit).await;
    fails(late, StatusCode::NotFound);
    f.clock.sleep(400);
    f.collect().await;
    assert_eq!(f.keys().await, 0);
}

#[tokio::test]
async fn recursive_removal_leaves_nothing_behind() {
    let f = fixture().await;
    f.mkdir("/keep").await;
    f.mkdir("/top").await;
    f.mkdir("/top/sub").await;
    f.mkdir("/top/sub/deeper").await;
    for number in 0..600 {
        let file = f.touch(&format!("/top/sub/{number}")).await;
        f.disk.write(file.id, 1);
    }
    let kept = f.touch("/top/sub/deeper/linked").await;
    f.disk.write(kept.id, 1);
    f.link("/top/sub/deeper/linked", "/keep/me").await.unwrap();
    fails(
        f.remove("/top", RemoveKind::Directory).await,
        StatusCode::NotEmpty,
    );
    fails(
        f.remove("/top", RemoveKind::File).await,
        StatusCode::IsDirectory,
    );
    fails(
        f.remove_as(&caller(5), "/top", RemoveKind::Recursive).await,
        StatusCode::PermissionDenied,
    );
    let deeper = f.stat("/top/sub/deeper").await.unwrap();
    f.remove("/top", RemoveKind::Recursive).await.unwrap();
    assert_eq!(f.list("/").await, ["keep"]);
    assert_eq!(f.collect().await.directories, 3);
    // A handle from before does not bring it back.
    let late = CreateFile {
        path: PathAt::new(deeper.id, "late"),
        ..creation(&root(), "", None)
    };
    fails(f.store.create_file(late).await, StatusCode::NotFound);
    f.clock.sleep(400);
    assert_eq!(f.collect().await.inodes, 600);
    assert_eq!(f.disk.count(), 1);
    assert_eq!(f.stat("/keep/me").await.unwrap().links, 1);
    f.remove("/keep", RemoveKind::Recursive).await.unwrap();
    f.collect().await;
    f.clock.sleep(400);
    f.collect().await;
    assert_eq!((f.disk.count(), f.keys().await), (0, 0));
}

#[tokio::test]
async fn lengths_survive_concurrent_writers_and_truncation() {
    let f = fixture().await;
    let id = f.touch("/f").await.id;
    for session in [1, 2] {
        let open = opening(&root(), "/f", Some(session));
        f.store.open_file(open).await.unwrap();
    }
    let sync = async |session, change: &dyn Fn(&mut SyncFile)| {
        let mut request = syncing(id, session);
        change(&mut request);
        let inode = f.store.sync_file(request).await?;
        let file = inode.file()?;
        Ok((file.length, file.truncate_version, file.lazy_length))
    };
    let written = |end, version| move |r: &mut SyncFile| r.written = length(end, version);
    let truncated = |end, version| move |r: &mut SyncFile| r.truncated = length(end, version);
    assert_eq!(sync(1, &written(100, 0)).await.unwrap(), (100, 0, false));
    assert_eq!(sync(2, &written(50, 0)).await.unwrap(), (100, 0, false));
    fails(sync(3, &written(500, 0)).await, StatusCode::NotFound);
    fails(sync(1, &written(500, 1)).await, StatusCode::InvalidArgument);

    // Extending needs no storage. Cutting asks it because of writer 2.
    assert_eq!(sync(1, &truncated(200, 0)).await.unwrap(), (200, 0, false));
    f.disk.cut(id, 30);
    f.disk.write(id, 40);
    assert_eq!(sync(1, &truncated(30, 0)).await.unwrap(), (40, 1, false));
    // Writer 2 finished 150 before that and reports it only now.
    assert_eq!(sync(2, &written(150, 0)).await.unwrap(), (40, 1, false));
    f.disk.write(id, 60);
    assert_eq!(sync(2, &written(60, 0)).await.unwrap(), (60, 1, false));

    // Small lazy appends to one chunk are stored once.
    let lazy = |end| {
        move |r: &mut SyncFile| {
            r.written = length(end, 1);
            r.lazy = true;
        }
    };
    f.disk.write(id, 90);
    assert_eq!(sync(1, &lazy(80)).await.unwrap(), (80, 1, true));
    assert_eq!(sync(1, &lazy(90)).await.unwrap(), (80, 1, true));
    f.disk.write(id, 1030);
    assert_eq!(sync(1, &lazy(1030)).await.unwrap(), (1030, 1, true));
    let close = closing(id, 1, length(1030, 1));
    let inode = f.store.close_file(close).await.unwrap();
    assert!(inode.file().unwrap().lazy_length);
    f.disk.write(id, 1040);
    let inode = f.store.close_file(closing(id, 2, None)).await.unwrap();
    let file = inode.file().unwrap();
    assert_eq!((file.length, file.lazy_length), (1040, false));

    let mut open = opening(&root(), "/f", Some(9));
    open.truncate = true;
    assert!(f.store.open_file(open).await.unwrap().must_truncate);
    f.disk.cut(id, 0);
    assert_eq!(sync(9, &truncated(0, 1)).await.unwrap(), (0, 2, false));
}

#[tokio::test]
async fn sessions_of_silent_clients_end_with_the_right_length() {
    let f = fixture().await;
    let mut ids = Vec::new();
    for (client, path) in [(1, "/dead"), (2, "/alive"), (3, "/pruned")] {
        let mut request = creation(&root(), path, Some(client));
        request.caller.client = ClientId(client);
        let id = f.store.create_file(request).await.unwrap().inode.id;
        f.disk.write(id, 77);
        ids.push(id);
    }
    for _ in 0..3 {
        f.clock.sleep(600);
        let lease = f.store.keep_alive(alive(2, vec![])).await.unwrap();
        assert_eq!(lease.timeout_micros, 900_000_000);
        let prune = PruneSessions {
            client: ClientId(3),
            sessions: vec![SessionRef {
                inode: ids[2],
                session: 3,
            }],
        };
        f.store.prune_sessions(prune).await.unwrap();
        f.collect().await;
    }
    for (path, end) in [("/dead", 77), ("/alive", 0), ("/pruned", 77)] {
        assert_eq!(f.stat(path).await.unwrap().file().unwrap().length, end);
    }
    let close = |client, id, written| {
        let mut request = closing(id, client, written);
        request.caller.client = ClientId(client);
        request
    };
    // A late close is harmless if nothing is lost by ignoring it.
    let late = close(1, ids[0], length(77, 0));
    f.store.close_file(late).await.unwrap();
    let lost = close(1, ids[0], length(78, 0));
    fails(f.store.close_file(lost).await, StatusCode::NotFound);
    f.store
        .close_file(close(2, ids[1], length(77, 0)))
        .await
        .unwrap();
    f.clock.sleep(5000);
    f.collect().await;
    assert_eq!(f.keys().await, 6, "three files and their names");
}

#[tokio::test]
async fn repeated_requests_take_effect_once() {
    let f = fixture().await;
    let me = |request| retried(root(), request);
    let first = f.touch_as(&me(1), "/f").await.unwrap();
    assert_eq!(f.touch_as(&me(1), "/f").await.unwrap(), first);
    fails(f.touch_as(&me(2), "/f").await, StatusCode::AlreadyExists);
    // Another client can use the same number.
    let mut other = me(1);
    other.client = ClientId(8);
    fails(f.touch_as(&other, "/f").await, StatusCode::AlreadyExists);
    f.mkdir_as(&me(3), "/d", 0o755).await.unwrap();
    f.mkdir_as(&me(3), "/d", 0o755).await.unwrap();

    let rename = renaming(&me(4), "/f", "/d/f", RenameKind::Replace);
    let moved = f.store.rename_entry(rename.clone()).await.unwrap();
    assert_eq!(f.store.rename_entry(rename).await.unwrap(), moved);
    f.remove_as(&me(5), "/d/f", RemoveKind::File).await.unwrap();
    // Someone else reuses the name before the retry.
    let other = f.touch("/d/f").await;
    f.remove_as(&me(5), "/d/f", RemoveKind::File).await.unwrap();
    assert_eq!(f.stat("/d/f").await.unwrap().id, other.id);

    // A truncation raises the version only once.
    f.store
        .open_file(opening(&root(), "/d/f", Some(1)))
        .await
        .unwrap();
    let mut sync = syncing(other.id, 1);
    sync.written = length(10, 0);
    f.store.sync_file(sync).await.unwrap();
    let mut cut = syncing(other.id, 1);
    cut.caller = me(6);
    cut.truncated = length(4, 0);
    let once = f.store.sync_file(cut.clone()).await.unwrap();
    assert_eq!(f.store.sync_file(cut).await.unwrap(), once);
    assert_eq!(once.file().unwrap().truncate_version, 1);

    f.clock.sleep(601);
    assert_eq!(f.collect().await.requests, 3);
}

#[tokio::test]
async fn a_locked_directory_only_changes_for_its_holder() {
    let f = fixture().await;
    let dir = f.mkdir("/d").await;
    f.touch("/d/f").await;
    let lock = async |client, action| {
        let mut caller = root();
        caller.client = ClientId(client);
        let request = LockDirectory {
            caller,
            inode: dir.id,
            action,
        };
        f.store.lock_directory(request).await
    };
    lock(7, LockAction::Take).await.unwrap();
    lock(7, LockAction::Take).await.unwrap();
    fails(lock(8, LockAction::Take).await, StatusCode::LockHeld);
    fails(lock(8, LockAction::Release).await, StatusCode::LockHeld);
    f.touch("/d/mine").await;
    lock(8, LockAction::Seize).await.unwrap();
    fails(f.touch_as(&root(), "/d/no").await, StatusCode::LockHeld);
    fails(
        f.remove("/d/f", RemoveKind::File).await,
        StatusCode::LockHeld,
    );
    fails(f.rename("/d/f", "/f").await, StatusCode::LockHeld);
    lock(7, LockAction::Clear).await.unwrap();
    fails(lock(7, LockAction::Release).await, StatusCode::NotFound);
    f.rename("/d/f", "/f").await.unwrap();
}

/// Several servers on one KV store move directories around. Whatever wins, the
/// tree stays a tree.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_renames_never_make_a_cycle() {
    let f = fixture().await;
    let mut ids = Vec::new();
    for number in 0..6 {
        ids.push(f.mkdir(&format!("/{number}")).await.id);
    }
    let mut tasks = Vec::new();
    for task in 0..4u64 {
        let store = attach(f.kv.clone(), f.disk.clone(), f.clock.clone()).await;
        let ids = ids.clone();
        tasks.push(tokio::spawn(async move {
            let mut random = task + 1;
            let mut moved = 0;
            for _ in 0..400 {
                random = random
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1);
                let (which, to) = ((random >> 33) as usize % 6, (random >> 45) as usize % 7);
                let Some(Some(inode)) = store
                    .stat_inodes(StatInodes {
                        inodes: vec![ids[which]],
                    })
                    .await
                    .unwrap()
                    .inodes
                    .pop()
                else {
                    panic!("a directory got lost");
                };
                let place = inode.directory().unwrap();
                let to = ids.get(to).copied().unwrap_or(ROOT_INODE);
                let request = RenameEntry {
                    caller: root(),
                    from: PathAt::new(place.parent, place.name.clone()),
                    to: PathAt::new(to, which.to_string()),
                    kind: RenameKind::NoReplace,
                    expected: Some(inode.id),
                };
                moved += u32::from(store.rename_entry(request).await.is_ok());
            }
            moved
        }));
    }
    let mut moved = 0;
    for task in tasks {
        moved += task.await.unwrap();
    }
    assert!(moved > 100, "{moved}");
    // Each directory is reachable from the root, exactly once.
    let mut found = Vec::new();
    let mut pending = vec![ROOT_INODE];
    while let Some(id) = pending.pop() {
        let request = ListDirectory {
            caller: root(),
            path: PathAt::inode(id),
            after: Bytes::new(),
            limit: 0,
            attributes: true,
        };
        for entry in f.store.list_directory(request).await.unwrap().entries {
            let inode = entry.attributes.unwrap();
            assert_eq!(inode.directory().unwrap().parent, id);
            found.push(entry.inode);
            pending.push(entry.inode);
        }
    }
    found.sort_unstable();
    ids.sort_unstable();
    assert_eq!(found, ids);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn servers_agree_on_exclusive_creation_and_link_counts() {
    let f = fixture().await;
    f.mkdir("/d").await;
    f.touch("/base").await;
    let mut tasks = Vec::new();
    for server in 0..4 {
        let store = attach(f.kv.clone(), f.disk.clone(), f.clock.clone()).await;
        tasks.push(tokio::spawn(async move {
            let mut won = 0;
            for number in 0..200 {
                let mut request = creation(&root(), &format!("/d/{number}"), None);
                request.exclusive = true;
                match store.create_file(request).await {
                    Ok(_) => won += 1,
                    Err(error) => assert_eq!(error.code(), StatusCode::AlreadyExists),
                }
                let link = MakeLink {
                    caller: root(),
                    existing: at("/base"),
                    follow: false,
                    path: at(&format!("/d/link-{server}-{number}")),
                };
                store.make_link(link).await.unwrap();
            }
            won
        }));
    }
    let mut won = 0;
    for task in tasks {
        won += task.await.unwrap();
    }
    assert_eq!(won, 200);
    assert_eq!(f.stat("/base").await.unwrap().links, 801);
    let entries = f.page("/d", "", 1024, true).await.unwrap().entries;
    assert_eq!(entries.len(), 1000);
    let mut ids: Vec<_> = entries.iter().map(|entry| entry.inode).collect();
    ids.sort_unstable();
    ids.dedup();
    assert_eq!(ids.len(), 201, "inode IDs are unique across servers");
}

#[tokio::test]
async fn data_of_many_files_goes_at_the_same_time() {
    let f = fixture().await;
    f.mkdir("/d").await;
    for number in 0..600 {
        let file = f.touch(&format!("/d/{number}")).await;
        f.disk.write(file.id, 1);
        f.remove(&format!("/d/{number}"), RemoveKind::File)
            .await
            .unwrap();
    }
    f.clock.0.fetch_add(301 * SECOND, Ordering::Relaxed);
    f.disk.down.store(true, Ordering::Relaxed);
    let done = f.store.collect().await.unwrap();
    assert_eq!((done.inodes, done.failed), (0, 600));
    assert_eq!(done.error.unwrap().code(), StatusCode::Unavailable);
    f.disk.down.store(false, Ordering::Relaxed);
    assert_eq!(f.collect().await.inodes, 600);
    assert_eq!(f.disk.count(), 0);
    let peak = f.disk.removing.lock().unwrap().1;
    assert!(peak > 1 && peak <= 64, "{peak} at once");
}

#[tokio::test]
async fn a_directory_of_blobs_has_no_entries_here() {
    let f = fixture().await;
    let make = async |path: &str, recursive| {
        let request = MakeDirectory {
            caller: root(),
            path: at(path),
            mode: 0o755,
            recursive,
            layout: None,
            blobs: true,
        };
        f.store.make_directory(request).await
    };
    let inode = make("/a/b/blobs", true).await.unwrap();
    assert!(inode.holds_blobs());
    let layout = &inode.directory().unwrap().layout;
    assert!(!matches!(layout.chains, ChainSelection::Unassigned));
    let above = f.store.stat_path(StatPath {
        caller: root(),
        path: at("/a/b"),
        follow: true,
    });
    assert!(!above.await.unwrap().holds_blobs());

    let refused = StatusCode::InvalidArgument;
    let create = creation(&root(), "/a/b/blobs/f", None);
    fails(f.store.create_file(create).await, refused);
    f.touch("/f").await;
    let into = renaming(&root(), "/f", "/a/b/blobs/f", RenameKind::Replace);
    fails(f.store.rename_entry(into).await, refused);
    let change = SetAttributes {
        layout: Some(Layout::template(TABLE, 4096, 2)),
        ..attributes(&root(), "/a/b/blobs")
    };
    fails(f.store.set_attributes(change).await, refused);

    // Its files count when it is removed or replaced.
    f.disk.write(inode.id, 1);
    let kept = f.remove("/a/b/blobs", RemoveKind::Any).await;
    fails(kept, StatusCode::NotEmpty);
    let other = make("/other", false).await.unwrap();
    let over = || renaming(&root(), "/other", "/a/b/blobs", RenameKind::Replace);
    fails(f.store.rename_entry(over()).await, StatusCode::NotEmpty);
    f.disk.cut(inode.id, 0);
    f.store.rename_entry(over()).await.unwrap();

    // The replaced one lasts until every client has noticed. So does one in a
    // tree that is removed as a whole.
    f.disk.write(other.id, 1);
    f.remove("/a", RemoveKind::Recursive).await.unwrap();
    f.collect().await;
    assert_eq!(f.disk.count(), 2);
    f.clock.sleep(301);
    f.collect().await;
    assert_eq!(f.disk.count(), 0);
    let gone = f.store.stat_inodes(StatInodes {
        inodes: vec![inode.id, other.id],
    });
    assert_eq!(gone.await.unwrap().inodes, vec![None, None]);
}

#[tokio::test]
async fn a_write_replaces_a_time_from_the_future() {
    let f = fixture().await;
    let opened = f.store.create_file(creation(&root(), "/f", Some(9))).await;
    let file = opened.unwrap().inode;
    let report = async |modified| {
        let mut request = syncing(file.id, 9);
        request.modified = Some(modified);
        f.store.sync_file(request).await.unwrap().modified
    };
    f.clock.sleep(10);
    let future = file.modified + 36_000 * SECOND;
    let set = SetAttributes {
        modified: Some(SetTime::At(future)),
        ..attributes(&root(), "/f")
    };
    let changed = f.store.set_attributes(set).await.unwrap().changed;
    f.clock.sleep(10);
    // This write happened before the time was set, and is only reported late.
    assert_eq!(report(changed - SECOND).await, future);
    let write = changed + 15 * SECOND;
    f.clock.sleep(10);
    assert_eq!(report(write).await, write);
    // An older write that is reported after it changes nothing.
    assert_eq!(report(write - SECOND).await, write);
}
