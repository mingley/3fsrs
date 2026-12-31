//! Native filesystem client over a metadata service and chunk storage.
//!
//! [`FsClient`] resolves names and opens files. File data goes straight to
//! storage. Metadata only learns the resulting length, at a sync or close.
//! Another client therefore sees all data once the writer has synced or
//! closed the file. It may see it earlier.

mod blobdir;
mod combine;
mod data;
mod file;
mod growth;
mod migrate;
mod remote;
mod spread;
mod storage;
mod trash;

use std::collections::HashMap;
use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use bytes::Bytes;
use threefs_core::{ClientId, InodeId, Result, StatusCode, ThreeFsError, UserInfo};
use threefs_proto::services::{
    Access, Caller, CreateFile, DirectoryPage, FilesystemStats, Inode, InodeData, KeepAlive,
    Layout, ListDirectory, LockAction, LockDirectory, MAX_OPENED, MakeDirectory, MakeLink,
    MakeSpecial, MakeSymlink, MetaService, OpenFile, PathAt, PruneSessions, RealPath, RemoveEntry,
    RemoveKind, RenameEntry, RenameKind, SessionRef, SetAttributes, SpecialKind, StatFilesystem,
    StatInodes, StatPath,
};

pub use blobdir::{Blob, BlobDirectory, BlobPage, BlobReader, BlobWriter, PutMode};
pub use data::{ChainTables, FileData, ReadOutcome};
pub use file::File;
pub use remote::RemoteMeta;
pub use storage::StoredFiles;
pub use trash::Emptied;
#[cfg(all(target_os = "linux", feature = "fuse"))]
pub(crate) use trash::may_discard;

use crate::codec::invalid;
use crate::store::{FileStore, Task, fetch, join_all};

/// Sessions ended by one request. Each needs a look into storage.
const PRUNE_BATCH: usize = 16;

/// Repeat a metadata call until it gets a definite answer. The request keeps
/// its ID, so the server recognizes a mutation that already took effect.
macro_rules! call {
    ($fs:expr, $method:ident, $request:expr) => {{
        let request = $request;
        let mut retry = crate::fs::Retry::new($fs.0.config.retry_for);
        loop {
            match $fs.0.meta.$method(request.clone()).await {
                Err(error) if crate::fs::is_transient(&error) => retry.wait(error).await?,
                result => break result,
            }
        }
    }};
}
use call;

fn is_transient(error: &ThreeFsError) -> bool {
    matches!(
        error.code(),
        StatusCode::Unavailable | StatusCode::TimedOut | StatusCode::TransactionConflict
    )
}

/// Between two rounds of background work.
const SHORTEST_PAUSE: Duration = Duration::from_millis(100);

struct Retry {
    end: Instant,
    pause: Duration,
}

impl Retry {
    fn new(retry_for: Duration) -> Self {
        Self {
            end: Instant::now() + retry_for,
            pause: Duration::from_millis(2),
        }
    }

    /// Returns the error once the time is over.
    async fn wait(&mut self, error: ThreeFsError) -> Result<()> {
        if Instant::now() + self.pause >= self.end {
            return Err(error);
        }
        tokio::time::sleep(self.pause).await;
        self.pause = (self.pause * 2).min(Duration::from_secs(1));
        Ok(())
    }
}

/// Microseconds since the Unix epoch.
pub(crate) fn now() -> i64 {
    let elapsed = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    elapsed.map_or(0, |elapsed| elapsed.as_micros() as i64)
}

/// Unpredictable, so that clients and opens cannot collide.
fn random() -> u128 {
    // Each state is keyed from the operating system's random numbers.
    let half = || u128::from(RandomState::new().build_hasher().finish());
    half() << 64 | half()
}

#[derive(Debug, Clone)]
pub struct FsConfig {
    /// Storage calls in flight for one operation.
    pub concurrency: usize,
    /// How long a metadata call is repeated while the service is unreachable.
    /// Must stay below the time for which the service remembers requests.
    pub retry_for: Duration,
    /// Full chunks from this offset on may be stored as erasure-coded
    /// stripes, if the storage has a place for them. Everything before it is
    /// replicated at first, and so are partial writes. None turns it off.
    pub stripe_from: Option<u64>,
}

impl Default for FsConfig {
    fn default() -> Self {
        Self {
            concurrency: 16,
            retry_for: Duration::from_secs(60),
            stripe_from: Some(64 << 20),
        }
    }
}

#[derive(Debug, Clone)]
pub struct OpenOptions {
    pub access: Access,
    pub truncate: bool,
    /// Create the file with this mode if the name does not exist.
    pub create: Option<u32>,
    /// Fail if the name exists. Only with `create`.
    pub exclusive: bool,
    /// Layout of a new file instead of the directory's. Only with `create`.
    pub layout: Option<Layout>,
}

impl OpenOptions {
    #[must_use]
    pub const fn new(access: Access) -> Self {
        Self {
            access,
            truncate: false,
            create: None,
            exclusive: false,
            layout: None,
        }
    }

    #[must_use]
    pub const fn truncate(mut self) -> Self {
        self.truncate = true;
        self
    }

    #[must_use]
    pub const fn create(mut self, mode: u32) -> Self {
        self.create = Some(mode);
        self
    }

    #[must_use]
    pub const fn exclusive(mut self) -> Self {
        self.exclusive = true;
        self
    }
}

struct Shared<M, S> {
    meta: M,
    store: Arc<S>,
    tables: ChainTables,
    config: FsConfig,
    client: ClientId,
    /// Sessions of files that were dropped without a successful close.
    orphans: Mutex<Vec<SessionRef>>,
    /// Number of [`File`]s per inode.
    opened: Mutex<HashMap<InodeId, usize>>,
    growth: growth::Growth,
}

/// Clones share one client identity.
pub struct FsClient<M, S>(Arc<Shared<M, S>>);

/// One of the reads of [`FsClient::read_many`].
pub struct ReadAt<'a, M: MetaService + Send, S: FileStore> {
    pub file: &'a File<M, S>,
    pub offset: u64,
    pub len: usize,
}

impl<M, S> Clone for FsClient<M, S> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<M, S> FsClient<M, S>
where
    M: MetaService + Send + 'static,
    S: FileStore + 'static,
{
    /// Reach the metadata service once, then keep this client's write
    /// sessions alive in the background until the last clone is dropped.
    /// Needs a Tokio runtime.
    pub async fn start(meta: M, store: S, tables: ChainTables, config: FsConfig) -> Result<Self> {
        let fs = Self::new(meta, store, tables, config);
        let pause = fs.maintain().await?;
        tokio::spawn(maintain(Arc::downgrade(&fs.0), pause));
        Ok(fs)
    }
}

async fn maintain<M, S>(shared: Weak<Shared<M, S>>, mut pause: Duration)
where
    M: MetaService + Send,
    S: FileStore + 'static,
{
    loop {
        tokio::time::sleep(pause).await;
        let Some(shared) = shared.upgrade() else {
            return;
        };
        // An expired session is opened again when it is needed.
        pause = FsClient(shared)
            .maintain()
            .await
            .unwrap_or(Duration::from_secs(1));
    }
}

impl<M: MetaService + Send, S: FileStore + 'static> FsClient<M, S> {
    /// A client without background work. The caller has to run
    /// [`Self::maintain`] while files are open for writing.
    pub fn new(meta: M, store: S, tables: ChainTables, config: FsConfig) -> Self {
        Self(Arc::new(Shared {
            meta,
            store: Arc::new(store),
            tables,
            config,
            client: ClientId(random()),
            orphans: Mutex::default(),
            opened: Mutex::default(),
            growth: growth::Growth::default(),
        }))
    }

    /// Extend the lease on all write sessions and on the data of open files,
    /// and end the sessions of files that were dropped without a close. Returns when to call this again.
    pub async fn maintain(&self) -> Result<Duration> {
        let client = self.0.client;
        let mut opened: Vec<_> = {
            let opened = self.0.opened.lock().expect("opened lock");
            opened.keys().copied().collect()
        };
        let lease = loop {
            let rest = opened.split_off(opened.len().min(MAX_OPENED));
            let lease = call!(self, keep_alive, KeepAlive { client, opened })?;
            if rest.is_empty() {
                break lease;
            }
            opened = rest;
        };
        let orphans = self.0.orphans.lock().expect("orphan lock").clone();
        for sessions in orphans.chunks(PRUNE_BATCH) {
            let request = PruneSessions {
                client,
                sessions: sessions.to_vec(),
            };
            call!(self, prune_sessions, request)?;
            let mut left = self.0.orphans.lock().expect("orphan lock");
            left.retain(|session| !sessions.contains(session));
        }
        let shorter = match lease.opened_micros {
            0 => lease.timeout_micros,
            opened => opened.min(lease.timeout_micros),
        };
        Ok(Duration::from_micros(shorter / 3).max(SHORTEST_PAUSE))
    }

    #[must_use]
    pub fn client(&self) -> ClientId {
        self.0.client
    }

    /// Identity of one new request.
    fn caller(&self, user: &UserInfo) -> Caller {
        // Directory entries keep the request that made them, without its
        // client. It therefore has to be unique among all clients.
        Caller {
            uid: user.uid,
            gid: user.gid,
            groups: user.groups.clone(),
            client: self.0.client,
            request: random(),
        }
    }

    /// Replace a recorded length that is only a lower bound.
    async fn settle(&self, mut inode: Inode) -> Result<Inode> {
        if let InodeData::File(file) = &inode.data
            && file.lazy_length
        {
            let data = FileData::resolve(&inode, &self.0.tables).await?;
            let stored = data
                .stored_length(&self.0.store, self.0.config.concurrency)
                .await?;
            let file = inode.file_mut()?;
            file.length = file.length.max(stored);
            file.lazy_length = false;
        }
        Ok(inode)
    }

    /// Open a file. Truncation is complete when this returns.
    ///
    /// Do not cancel this call with write access. The service may then keep a
    /// session that this client does not know, until the client stops.
    pub async fn open(
        &self,
        user: &UserInfo,
        path: PathAt,
        options: OpenOptions,
    ) -> Result<File<M, S>> {
        let OpenOptions {
            access,
            truncate,
            create,
            exclusive,
            layout,
        } = options;
        let session = access.writes().then(random);
        let caller = self.caller(user);
        let opened = if let Some(mode) = create {
            let request = CreateFile {
                caller,
                path,
                mode,
                access,
                exclusive,
                truncate,
                layout,
                session,
            };
            call!(self, create_file, request)?
        } else {
            if exclusive || layout.is_some() {
                return Err(invalid("these open options need `create`"));
            }
            let request = OpenFile {
                caller,
                path,
                access,
                truncate,
                directory: false,
                session,
            };
            call!(self, open_file, request)?
        };
        let file = File::new(self.clone(), user.clone(), access, session, opened.inode).await?;
        if opened.must_truncate {
            file.truncate(0).await?;
        }
        Ok(file)
    }

    /// Many reads as [`File::read_at`] does them, each with its own result, in
    /// the order of `reads`. Reads that go to the same chain travel together,
    /// also those of different files, so that small ones cost much less than
    /// one by one.
    pub async fn read_many(&self, reads: &[ReadAt<'_, M, S>]) -> Vec<Result<Bytes>> {
        let limit = self.0.config.concurrency;
        let mut wanted = Vec::new();
        let mut plans = Vec::with_capacity(reads.len());
        for read in reads {
            let plan = if read.file.belongs_to(self) {
                read.file.plan(read.offset, read.len).map(Some)
            } else {
                Ok(None)
            };
            if let Ok(Some((plan, _))) = &plan {
                wanted.extend_from_slice(&plan.reads);
            }
            plans.push(plan);
        }
        let mut answers = fetch(&self.0.store, limit, &wanted).await.into_iter();
        let mut done = Vec::with_capacity(reads.len());
        let mut again: Vec<Task<'_, _>> = Vec::new();
        let mut places = Vec::new();
        for (index, plan) in plans.into_iter().enumerate() {
            let outcome = match plan {
                Ok(Some((plan, length))) => {
                    let answers = answers.by_ref().take(plan.reads.len());
                    plan.finish(answers.collect::<Vec<_>>(), length).map(Some)
                }
                Ok(None) => Ok(None),
                Err(error) => Err(error),
            };
            done.push(match outcome {
                Ok(Some(outcome)) if !outcome.sparse => Ok(outcome.data),
                // Near the end of the file, in a hole or after a move. Only the
                // ordinary read knows what to do there.
                Ok(_) => {
                    let read = &reads[index];
                    again.push(Box::pin(read.file.read_at(read.offset, read.len)));
                    places.push(index);
                    Ok(Bytes::new())
                }
                Err(error) => Err(error),
            });
        }
        for (index, data) in places.into_iter().zip(join_all(limit, again).await) {
            done[index] = data;
        }
        done
    }

    /// Set the length of a file that need not be open.
    pub async fn truncate(&self, user: &UserInfo, path: PathAt, length: u64) -> Result<()> {
        let options = OpenOptions::new(Access::Write);
        let file = self.open(user, path, options).await?;
        file.truncate(length).await?;
        file.close().await
    }

    /// Attributes with an exact length, as far as writers have synced.
    pub async fn stat(&self, user: &UserInfo, path: PathAt, follow: bool) -> Result<Inode> {
        let caller = self.caller(user);
        let request = StatPath {
            caller,
            path,
            follow,
        };
        self.settle(call!(self, stat_path, request)?).await
    }

    /// Attributes by ID, without permission checks on the way there. `None`
    /// stands for an inode that does not exist.
    pub async fn stat_inodes(&self, inodes: Vec<InodeId>) -> Result<Vec<Option<Inode>>> {
        let batch = call!(self, stat_inodes, StatInodes { inodes })?;
        let mut tasks: Vec<Task<'_, _>> = Vec::with_capacity(batch.inodes.len());
        for inode in batch.inodes {
            tasks.push(Box::pin(async move {
                match inode {
                    Some(inode) => self.settle(inode).await.map(Some),
                    None => Ok(None),
                }
            }));
        }
        let settled = join_all(self.0.config.concurrency, tasks).await;
        settled.into_iter().collect()
    }

    pub async fn make_directory(
        &self,
        user: &UserInfo,
        path: PathAt,
        mode: u32,
        recursive: bool,
        layout: Option<Layout>,
    ) -> Result<Inode> {
        let request = MakeDirectory {
            caller: self.caller(user),
            path,
            mode,
            recursive,
            layout,
            blobs: false,
        };
        call!(self, make_directory, request)
    }

    /// Make a directory for [`Self::blob_directory`]. Its files never reach the
    /// metadata service. The chains, chunk size and stripe are fixed from now
    /// on. Without a layout, they come from the directory above.
    pub async fn make_blob_directory(
        &self,
        user: &UserInfo,
        path: PathAt,
        mode: u32,
        layout: Option<Layout>,
    ) -> Result<Inode> {
        let request = MakeDirectory {
            caller: self.caller(user),
            path,
            mode,
            recursive: false,
            layout,
            blobs: true,
        };
        call!(self, make_directory, request)
    }

    pub async fn make_symlink(
        &self,
        user: &UserInfo,
        path: PathAt,
        target: impl Into<Bytes> + Send,
    ) -> Result<Inode> {
        let request = MakeSymlink {
            caller: self.caller(user),
            path,
            target: target.into(),
        };
        call!(self, make_symlink, request)
    }

    pub async fn make_special(
        &self,
        user: &UserInfo,
        path: PathAt,
        mode: u32,
        kind: SpecialKind,
    ) -> Result<Inode> {
        let request = MakeSpecial {
            caller: self.caller(user),
            path,
            mode,
            kind,
        };
        call!(self, make_special, request)
    }

    /// Add the name `path` for `existing`. `follow` applies to a symbolic
    /// link at the end of `existing`.
    pub async fn make_link(
        &self,
        user: &UserInfo,
        existing: PathAt,
        follow: bool,
        path: PathAt,
    ) -> Result<Inode> {
        let request = MakeLink {
            caller: self.caller(user),
            existing,
            follow,
            path,
        };
        self.settle(call!(self, make_link, request)?).await
    }

    pub async fn remove(&self, user: &UserInfo, path: PathAt, kind: RemoveKind) -> Result<()> {
        let request = RemoveEntry {
            caller: self.caller(user),
            path,
            kind,
            expected: None,
        };
        call!(self, remove_entry, request).map(|_| ())
    }

    pub async fn rename(
        &self,
        user: &UserInfo,
        from: PathAt,
        to: PathAt,
        kind: RenameKind,
    ) -> Result<Inode> {
        let request = RenameEntry {
            caller: self.caller(user),
            from,
            to,
            kind,
            expected: None,
        };
        self.settle(call!(self, rename_entry, request)?).await
    }

    /// One page of names after `after`. See [`ListDirectory`].
    pub async fn list(
        &self,
        user: &UserInfo,
        path: PathAt,
        after: impl Into<Bytes> + Send,
        limit: u32,
        attributes: bool,
    ) -> Result<DirectoryPage> {
        let request = ListDirectory {
            caller: self.caller(user),
            path,
            after: after.into(),
            limit,
            attributes,
        };
        let mut page = call!(self, list_directory, request)?;
        let mut tasks: Vec<Task<'_, Result<()>>> = Vec::new();
        for entry in &mut page.entries {
            if let Some(inode) = entry.attributes.take() {
                tasks.push(Box::pin(async move {
                    entry.attributes = Some(self.settle(inode).await?);
                    Ok(())
                }));
            }
        }
        for settled in join_all(self.0.config.concurrency, tasks).await {
            settled?;
        }
        Ok(page)
    }

    /// Change the attributes that `change` receives as `None`. To change a
    /// length, use [`Self::truncate`] or [`File::truncate`].
    pub async fn set_attributes(
        &self,
        user: &UserInfo,
        path: PathAt,
        follow: bool,
        change: impl FnOnce(&mut SetAttributes) + Send,
    ) -> Result<Inode> {
        let mut request = SetAttributes {
            caller: self.caller(user),
            path,
            follow,
            uid: None,
            gid: None,
            mode: None,
            iflags: None,
            accessed: None,
            modified: None,
            layout: None,
        };
        change(&mut request);
        self.settle(call!(self, set_attributes, request)?).await
    }

    pub async fn real_path(&self, user: &UserInfo, path: PathAt) -> Result<Bytes> {
        let caller = self.caller(user);
        Ok(call!(self, real_path, RealPath { caller, path })?.path)
    }

    pub async fn lock_directory(
        &self,
        user: &UserInfo,
        inode: InodeId,
        action: LockAction,
    ) -> Result<()> {
        let request = LockDirectory {
            caller: self.caller(user),
            inode,
            action,
        };
        call!(self, lock_directory, request).map(|_| ())
    }

    pub async fn stat_filesystem(&self, user: &UserInfo) -> Result<FilesystemStats> {
        let caller = self.caller(user);
        call!(self, stat_filesystem, StatFilesystem { caller })
    }
}
