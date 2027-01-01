//! Kernel requests as calls of the file client.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use bytes::{BufMut, Bytes, BytesMut};
use rustix::io::Errno;
use threefs_core::{Gid, InodeId, StatusCode, ThreeFsError, Uid, UserInfo};
use threefs_proto::services::{
    Access, EntryKind, Inode, InodeData, MetaService, PERMISSION_BITS, PathAt, RemoveKind,
    RenameKind, SetTime, SpecialKind,
};

use super::MountOptions;
use super::blobs::{BlobFile, Blobs, Listed, is_blob};
use super::wire::{self, Answer, Body, Request, inode_id, node_id};
use crate::fs::BlobDirectory;
use crate::store::FileStore;
use crate::{File, FsClient, OpenOptions};

const O_ACCMODE: u32 = 0o3;
pub(super) const O_EXCL: u32 = 0o200;
pub(super) const O_TRUNC: u32 = 0o1000;
pub(super) const O_APPEND: u32 = 0o2000;
pub(super) const S_IFMT: u32 = 0o170_000;
/// How long the supplementary groups of a process are remembered.
const GROUPS_FOR: Duration = Duration::from_secs(1);
const MAX_GROUPS_CACHED: usize = 4096;

/// What the kernel was told about files not long ago, and still believes. It
/// would apply an old length even to a file that is opened later.
#[derive(Default)]
struct Told {
    since: Option<Instant>,
    /// Length and time of each file in this period, and in the one before.
    now: HashMap<u64, (u64, i64)>,
    before: HashMap<u64, (u64, i64)>,
}

impl Told {
    fn turn(&mut self, period: Duration) {
        if self.since.is_none_or(|since| since.elapsed() >= period) {
            let old = self.since.is_none_or(|since| since.elapsed() >= period * 2);
            self.before = std::mem::take(&mut self.now);
            if old {
                self.before = HashMap::new();
            }
            self.since = Some(Instant::now());
        }
    }

    fn note(&mut self, period: Duration, node: u64, seen: (u64, i64)) {
        self.turn(period);
        self.now.insert(node, seen);
    }

    /// Whether the kernel can believe something else than this.
    fn is_wrong(&mut self, period: Duration, node: u64, seen: (u64, i64)) -> bool {
        self.turn(period);
        let told = [self.now.remove(&node), self.before.remove(&node)];
        told.into_iter().flatten().any(|told| told != seen)
    }
}

/// `None` for anything but a file.
fn extent(inode: &Inode) -> Option<(u64, i64)> {
    let file = inode.file().ok()?;
    Some((file.length, inode.modified))
}

pub(super) fn errno(error: ThreeFsError) -> Errno {
    match error.code() {
        StatusCode::InvalidArgument | StatusCode::NotFile => Errno::INVAL,
        StatusCode::NotFound => Errno::NOENT,
        StatusCode::AlreadyExists => Errno::EXIST,
        StatusCode::PermissionDenied => Errno::ACCESS,
        // `ENOSYS` would make the kernel stop asking altogether.
        StatusCode::Unimplemented => Errno::OPNOTSUPP,
        StatusCode::NotEmpty => Errno::NOTEMPTY,
        StatusCode::NotDirectory => Errno::NOTDIR,
        StatusCode::IsDirectory => Errno::ISDIR,
        StatusCode::TooManySymlinks => Errno::LOOP,
        StatusCode::NameTooLong => Errno::NAMETOOLONG,
        StatusCode::TooManyLinks => Errno::MLINK,
        StatusCode::LockHeld => Errno::NOLCK,
        StatusCode::FileTooLarge => Errno::FBIG,
        StatusCode::NoSpace => Errno::NOSPC,
        StatusCode::TimedOut => Errno::TIMEDOUT,
        _ => Errno::IO,
    }
}

/// An open directory. Positions count entries, with `.` and `..` first.
pub(super) struct Directory {
    user: UserInfo,
    inode: InodeId,
    parent: InodeId,
    listing: tokio::sync::Mutex<Listing>,
}

#[derive(Default)]
struct Listing {
    /// Position and preceding name of each page read so far.
    marks: Vec<(u64, Bytes)>,
    /// The page that starts at the last used mark.
    start: u64,
    entries: Vec<Listed>,
    more: bool,
}

pub(super) enum Handle<M: MetaService + Send, S: FileStore> {
    File(Arc<File<M, S>>),
    Directory(Arc<Directory>),
    Blob(Arc<BlobFile<M, S>>),
}

type Writers<M, S> = HashMap<InodeId, Vec<Arc<File<M, S>>>>;
/// Process, user and group ID.
type Process = (u32, u32, u32);

pub struct Filesystem<M: MetaService + Send, S: FileStore> {
    pub(super) fs: FsClient<M, S>,
    pub(super) options: MountOptions,
    pub(super) handles: RwLock<HashMap<u64, Handle<M, S>>>,
    next_handle: AtomicU64,
    /// Files open for writing in this mount, by inode. Their length is not
    /// known to the metadata service until they are synced.
    writers: Mutex<Writers<M, S>>,
    groups: Mutex<HashMap<Process, (Instant, Vec<Gid>)>>,
    pub(super) blobs: Blobs<M, S>,
    told: [Mutex<Told>; 16],
    pub(super) device: Arc<std::fs::File>,
    /// Length of the path that this is mounted on.
    pub(super) path_len: usize,
    /// Whether files that bypass the page cache can be mapped.
    maps_direct: bool,
}

/// Keep a future on the heap. It is built in this frame, not in that of the
/// caller, which without optimization has room for every future it awaits. All
/// of them together would not fit on the stack of a worker.
fn heap<F: Future>(build: impl FnOnce() -> F) -> Pin<Box<F>> {
    Box::pin(build())
}

impl<M, S> Filesystem<M, S>
where
    M: MetaService + Send + Sync + 'static,
    S: FileStore + 'static,
{
    pub fn new(
        fs: FsClient<M, S>,
        options: MountOptions,
        device: Arc<std::fs::File>,
        path_len: usize,
        maps_direct: bool,
    ) -> Self {
        Self {
            fs,
            options,
            handles: RwLock::default(),
            next_handle: AtomicU64::new(1),
            writers: Mutex::default(),
            groups: Mutex::default(),
            blobs: Blobs::default(),
            told: Default::default(),
            device,
            path_len,
            maps_direct,
        }
    }

    pub fn needs_no_reply(&self, request: &Request) -> bool {
        // An interrupted request still gets its regular reply.
        matches!(
            request.opcode,
            wire::FORGET | wire::BATCH_FORGET | wire::INTERRUPT
        )
    }

    pub async fn serve(&self, request: Request) -> Answer<Bytes> {
        let node = inode_id(request.node);
        let mut body = request.body.clone();
        if is_blob(request.node) {
            if let Some(answer) = heap(|| self.serve_blob(&request, body.clone())).await {
                return answer;
            }
        } else if matches!(
            request.opcode,
            wire::LOOKUP
                | wire::CREATE
                | wire::MKNOD
                | wire::MKDIR
                | wire::SYMLINK
                | wire::LINK
                | wire::UNLINK
                | wire::RMDIR
                | wire::RENAME
                | wire::RENAME2
        ) && let Some(answer) = heap(|| self.serve_names(&request, body.clone())).await?
        {
            return Ok(answer);
        }
        match request.opcode {
            wire::LOOKUP => {
                let name = body.name()?;
                let user = self.user(&request);
                let path = PathAt::new(node, name);
                let found = heap(|| self.fs.stat(&user, path, false)).await;
                match found {
                    Ok(inode) => self.entry(inode).await,
                    Err(error)
                        if error.code() == StatusCode::NotFound
                            && !self.options.negative_timeout.is_zero() =>
                    {
                        Ok(self.missing_entry())
                    }
                    Err(error) => Err(errno(error)),
                }
            }
            wire::GETATTR => Ok(self.attributes_reply(&self.attributes(node).await?)),
            wire::SETATTR => heap(|| self.set_attributes(&request, node, body)).await,
            wire::READLINK => match self.attributes(node).await?.data {
                InodeData::Symlink(target) => Ok(target),
                _ => Err(Errno::INVAL),
            },
            wire::SYMLINK => {
                let path = PathAt::new(node, body.name()?);
                let target = body.name()?;
                let user = self.user(&request);
                let made = heap(|| self.fs.make_symlink(&user, path, target)).await;
                self.entry(made.map_err(errno)?).await
            }
            wire::MKNOD => heap(|| self.make_node(&request, node, body)).await,
            wire::MKDIR => {
                let mode = body.u32()? & PERMISSION_BITS;
                body.skip(4)?;
                let path = PathAt::new(node, body.name()?);
                let user = self.user(&request);
                let made = heap(|| self.fs.make_directory(&user, path, mode, false, None)).await;
                self.entry(made.map_err(errno)?).await
            }
            wire::UNLINK | wire::RMDIR => {
                let kind = if request.opcode == wire::RMDIR {
                    RemoveKind::Directory
                } else {
                    RemoveKind::File
                };
                let path = PathAt::new(node, body.name()?);
                let user = self.user(&request);
                let removed = heap(|| self.fs.remove(&user, path, kind)).await;
                removed.map_err(errno).map(|()| Bytes::new())
            }
            wire::RENAME | wire::RENAME2 => {
                let target = inode_id(body.u64()?);
                let mut flags = 0;
                if request.opcode == wire::RENAME2 {
                    flags = body.u32()?;
                    body.skip(4)?;
                }
                let kind = match flags {
                    0 => RenameKind::Replace,
                    1 => RenameKind::NoReplace,
                    2 => RenameKind::Exchange,
                    _ => return Err(Errno::INVAL),
                };
                let from = PathAt::new(node, body.name()?);
                let to = PathAt::new(target, body.name()?);
                let user = self.user(&request);
                let moved = heap(|| self.fs.rename(&user, from, to, kind)).await;
                moved.map_err(errno).map(|_| Bytes::new())
            }
            wire::LINK => {
                let existing = PathAt::inode(inode_id(body.u64()?));
                let path = PathAt::new(node, body.name()?);
                let user = self.user(&request);
                let linked = heap(|| self.fs.make_link(&user, existing, false, path)).await;
                self.entry(linked.map_err(errno)?).await
            }
            wire::OPEN => {
                let flags = body.u32()?;
                let mut options = OpenOptions::new(access(flags)?);
                options.truncate = flags & O_TRUNC != 0 && options.access.writes();
                let user = self.user(&request);
                let (_, handle) = heap(|| self.open(&user, PathAt::inode(node), options)).await?;
                Ok(self.open_reply(handle, self.direct(flags)))
            }
            wire::CREATE => {
                let flags = body.u32()?;
                let mode = body.u32()? & PERMISSION_BITS;
                body.skip(8)?;
                let mut options = OpenOptions::new(access(flags)?).create(mode);
                options.exclusive = flags & O_EXCL != 0;
                options.truncate = flags & O_TRUNC != 0 && options.access.writes();
                let path = PathAt::new(node, body.name()?);
                let user = self.user(&request);
                let (inode, handle) = heap(|| self.open(&user, path, options)).await?;
                let mut out = BytesMut::from(&self.entry(inode).await?[..]);
                out.extend_from_slice(&self.open_reply(handle, self.direct(flags)));
                Ok(out.freeze())
            }
            wire::READ => {
                let file = self.file(body.u64()?)?;
                let offset = body.u64()?;
                let len = body.u32()? as usize;
                // Holes in front of another handle's unsynced data.
                self.publish(node, Some(&file)).await?;
                file.read_at(offset, len).await.map_err(errno)
            }
            wire::WRITE => {
                let file = self.file(body.u64()?)?;
                let offset = body.u64()?;
                let len = body.u32()?;
                body.skip(20)?;
                let data = body.take(len as usize)?;
                heap(|| file.write_at(offset, data)).await.map_err(errno)?;
                let mut out = BytesMut::with_capacity(8);
                out.put_u32_ne(len);
                out.put_u32_ne(0);
                Ok(out.freeze())
            }
            wire::STATFS => heap(|| self.stat_filesystem(&request)).await,
            // Runs at every close of a descriptor, which reports the error.
            wire::FLUSH | wire::FSYNC => {
                let file = self.file(body.u64()?)?;
                heap(|| file.sync()).await.map_err(errno)?;
                Ok(Bytes::new())
            }
            wire::RELEASE => {
                let Some(Handle::File(file)) = self.take(body.u64()?) else {
                    return Err(Errno::BADF);
                };
                heap(|| self.release(&file)).await?;
                Ok(Bytes::new())
            }
            wire::OPENDIR => heap(|| self.open_directory(&request, node)).await,
            wire::READDIR | wire::READDIRPLUS => {
                let plus = request.opcode == wire::READDIRPLUS;
                heap(|| self.read_directory(body, plus)).await
            }
            wire::RELEASEDIR => {
                self.take(body.u64()?);
                Ok(Bytes::new())
            }
            // Every change of a directory is durable once it is acknowledged.
            wire::FSYNCDIR => Ok(Bytes::new()),
            wire::DESTROY => {
                heap(|| self.close_all()).await;
                Ok(Bytes::new())
            }
            wire::IOCTL => heap(|| self.ioctl(&request, body)).await,
            wire::FALLOCATE => heap(|| self.allocate(node, body)).await,
            wire::SETXATTR => heap(|| self.set_attribute(&request, body)).await,
            wire::GETXATTR => heap(|| self.get_attribute(request.node, body)).await,
            wire::LISTXATTR => heap(|| self.list_attributes(request.node, body)).await,
            wire::REMOVEXATTR => heap(|| self.remove_attribute(&request, body)).await,
            // The kernel then falls back to a generic way, if there is one.
            _ => Err(Errno::NOSYS),
        }
    }

    pub(super) fn user(&self, request: &Request) -> UserInfo {
        UserInfo {
            uid: Uid(request.uid),
            gid: Gid(request.gid),
            groups: self.groups_of(request),
        }
    }

    /// The kernel does not send supplementary groups.
    fn groups_of(&self, request: &Request) -> Vec<Gid> {
        if request.uid == 0 {
            return Vec::new();
        }
        let key = (request.pid, request.uid, request.gid);
        let mut cache = self.groups.lock().expect("group lock");
        if let Some((since, groups)) = cache.get(&key)
            && since.elapsed() < GROUPS_FOR
        {
            return groups.clone();
        }
        let status = std::fs::read_to_string(format!("/proc/{}/status", request.pid));
        let groups: Vec<_> = status
            .unwrap_or_default()
            .lines()
            .find_map(|line| line.strip_prefix("Groups:"))
            .unwrap_or_default()
            .split_whitespace()
            .filter_map(|group| group.parse().ok().map(Gid))
            .collect();
        if cache.len() >= MAX_GROUPS_CACHED {
            cache.clear();
        }
        cache.insert(key, (Instant::now(), groups.clone()));
        groups
    }

    fn put_timeout(out: &mut BytesMut, timeouts: &[Duration]) {
        for timeout in timeouts {
            out.put_u64_ne(timeout.as_secs());
        }
        for timeout in timeouts {
            out.put_u32_ne(timeout.subsec_nanos());
        }
    }

    pub(super) fn missing_entry(&self) -> Bytes {
        let mut out = BytesMut::with_capacity(128);
        out.put_u64_ne(0);
        out.put_u64_ne(0);
        Self::put_timeout(&mut out, &[self.options.negative_timeout, Duration::ZERO]);
        out.resize(128, 0);
        out.freeze()
    }

    pub(super) fn entry_reply(&self, node: u64, inode: &Inode, cached: bool) -> Bytes {
        let mut out = BytesMut::with_capacity(128);
        out.put_u64_ne(node);
        out.put_u64_ne(0); // generation
        let options = &self.options;
        let mut timeouts = [options.entry_timeout, options.attribute_timeout];
        if !cached {
            timeouts = [Duration::ZERO; 2];
        }
        if cached {
            self.told(node, inode);
        }
        Self::put_timeout(&mut out, &timeouts);
        wire::put_attributes(&mut out, inode);
        out.freeze()
    }

    pub(super) fn attributes_reply(&self, inode: &Inode) -> Bytes {
        self.told(node_id(inode.id), inode);
        let mut out = BytesMut::with_capacity(104);
        Self::put_timeout(&mut out, &[self.options.attribute_timeout]);
        out.put_u32_ne(0);
        wire::put_attributes(&mut out, inode);
        out.freeze()
    }

    async fn entry(&self, inode: Inode) -> Answer<Bytes> {
        let inode = self.refresh(inode).await?;
        Ok(self.found_entry(&inode))
    }

    fn told_by(&self, node: u64) -> std::sync::MutexGuard<'_, Told> {
        let shard = &self.told[node as usize % self.told.len()];
        shard.lock().expect("attribute lock")
    }

    fn told(&self, node: u64, inode: &Inode) {
        let period = self.options.attribute_timeout;
        if let Some(seen) = extent(inode).filter(|_| !period.is_zero()) {
            self.told_by(node).note(period, node, seen);
        }
    }

    /// A file that is opened after someone else closed it has to show all that
    /// they wrote.
    fn correct(&self, inode: &Inode) {
        let period = self.options.attribute_timeout;
        let node = node_id(inode.id);
        if let Some(seen) = extent(inode).filter(|_| !period.is_zero())
            && !self.has_writers(inode.id)
            && self.told_by(node).is_wrong(period, node, seen)
        {
            // A negative offset spares the pages, which every open drops.
            let mut body = BytesMut::with_capacity(24);
            body.put_u64_ne(node);
            body.put_i64_ne(-1);
            body.put_i64_ne(0);
            super::notify(&self.device, wire::NOTIFY_INVAL_INODE, &body);
        }
    }

    /// The kernel will know this inode.
    fn found_entry(&self, inode: &Inode) -> Bytes {
        self.found(inode);
        self.entry_reply(node_id(inode.id), inode, true)
    }

    /// Attributes that came from the service, unless this mount knows better.
    async fn refresh(&self, inode: Inode) -> Answer<Inode> {
        if self.has_writers(inode.id) {
            return self.attributes(inode.id).await;
        }
        Ok(inode)
    }

    fn has_writers(&self, inode: InodeId) -> bool {
        let writers = self.writers.lock().expect("writer lock");
        writers.contains_key(&inode)
    }

    pub(super) async fn attributes(&self, inode: InodeId) -> Answer<Inode> {
        self.publish(inode, None).await?;
        let found = self.fs.stat_inodes(vec![inode]).await.map_err(errno)?;
        found.into_iter().flatten().next().ok_or(Errno::STALE)
    }

    /// Let the service know what this mount wrote to a file so far.
    pub(super) async fn publish(
        &self,
        inode: InodeId,
        except: Option<&Arc<File<M, S>>>,
    ) -> Answer<()> {
        let files: Vec<_> = {
            let writers = self.writers.lock().expect("writer lock");
            let Some(files) = writers.get(&inode) else {
                return Ok(());
            };
            let others = files
                .iter()
                .filter(|file| except.is_none_or(|except| !Arc::ptr_eq(file, except)));
            others.cloned().collect()
        };
        for file in files {
            file.sync_lazy().await.map_err(errno)?;
        }
        Ok(())
    }

    pub(super) fn insert(&self, handle: Handle<M, S>) -> u64 {
        let id = self.next_handle.fetch_add(1, Ordering::Relaxed);
        let mut handles = self.handles.write().expect("handle lock");
        handles.insert(id, handle);
        id
    }

    pub(super) fn take(&self, id: u64) -> Option<Handle<M, S>> {
        self.handles.write().expect("handle lock").remove(&id)
    }

    pub(super) fn file(&self, id: u64) -> Answer<Arc<File<M, S>>> {
        match self.handles.read().expect("handle lock").get(&id) {
            Some(Handle::File(file)) => Ok(file.clone()),
            _ => Err(Errno::BADF),
        }
    }

    pub(super) async fn open(
        &self,
        user: &UserInfo,
        path: PathAt,
        options: OpenOptions,
    ) -> Answer<(Inode, u64)> {
        let writes = options.access.writes();
        let file = self.fs.open(user, path, options).await.map_err(errno)?;
        let file = Arc::new(file);
        let inode = file.inode();
        self.correct(&inode);
        if writes {
            let mut writers = self.writers.lock().expect("writer lock");
            writers.entry(inode.id).or_default().push(file.clone());
        }
        Ok((inode, self.insert(Handle::File(file))))
    }

    /// Whether an open file bypasses the page cache.
    ///
    /// Files open for writing do. The kernel puts a write into the page cache
    /// before it sends it. When it drops the page in between, which happens as
    /// soon as it learns of any other change to the file, then a read of
    /// someone else can bring the old content back for good.
    ///
    /// Reads with `O_DIRECT` do, because the kernel would cut and pad them by
    /// the length that it remembers.
    pub(super) fn direct(&self, flags: u32) -> u32 {
        let asked = flags & rustix::fs::OFlags::DIRECT.bits() != 0;
        let direct = match flags & O_ACCMODE {
            0 => asked,
            1 => self.maps_direct,
            _ => asked || self.maps_direct,
        };
        if direct { wire::FOPEN_DIRECT_IO } else { 0 }
    }

    pub(super) fn open_reply(&self, handle: u64, extra: u32) -> Bytes {
        let mut flags = wire::FOPEN_PARALLEL_DIRECT_WRITES | extra;
        if self.options.direct_io {
            flags |= wire::FOPEN_DIRECT_IO;
        }
        let mut out = BytesMut::with_capacity(16);
        out.put_u64_ne(handle);
        out.put_u32_ne(flags);
        out.put_u32_ne(0);
        out.freeze()
    }

    async fn release(&self, file: &Arc<File<M, S>>) -> Answer<()> {
        let closed = file.close().await;
        let inode = file.inode().id;
        let mut writers = self.writers.lock().expect("writer lock");
        if let Some(files) = writers.get_mut(&inode) {
            files.retain(|other| !Arc::ptr_eq(file, other));
            if files.is_empty() {
                writers.remove(&inode);
            }
        }
        closed.map_err(errno)
    }

    /// Undo [`Self::open`].
    pub(super) async fn release_handle(&self, handle: u64) -> Answer<()> {
        match self.take(handle) {
            Some(Handle::File(file)) => self.release(&file).await,
            _ => Err(Errno::BADF),
        }
    }

    /// The kernel released every handle before, unless the mount was forced
    /// off. The client's background work settles what fails here.
    async fn close_all(&self) {
        let handles = std::mem::take(&mut *self.handles.write().expect("handle lock"));
        for handle in handles.into_values() {
            match handle {
                Handle::File(file) => drop(self.release(&file).await),
                Handle::Blob(file) => drop(self.release_blob(&file).await),
                Handle::Directory(_) => {}
            }
        }
    }

    async fn make_node(&self, request: &Request, parent: InodeId, mut body: Body) -> Answer<Bytes> {
        let mode = body.u32()?;
        body.skip(12)?;
        let path = PathAt::new(parent, body.name()?);
        let user = self.user(request);
        let permissions = mode & PERMISSION_BITS;
        let kind = match mode & S_IFMT {
            0 | 0o100_000 => {
                let options = OpenOptions::new(Access::Read)
                    .create(permissions)
                    .exclusive();
                let file = self.fs.open(&user, path, options).await.map_err(errno)?;
                return Ok(self.found_entry(&file.inode()));
            }
            0o010_000 => SpecialKind::Fifo,
            0o140_000 => SpecialKind::Socket,
            _ => return Err(Errno::PERM),
        };
        let made = self.fs.make_special(&user, path, permissions, kind).await;
        self.entry(made.map_err(errno)?).await
    }

    async fn set_attributes(&self, request: &Request, inode: InodeId, body: Body) -> Answer<Bytes> {
        let change = wire::Change::read(body)?;
        let user = self.user(request);
        if let Some(size) = change.size {
            // A truncation counts from what the service knows.
            self.publish(inode, None).await?;
            if let Some(handle) = change.handle {
                self.file(handle)?.truncate(size).await.map_err(errno)?;
            } else {
                let path = PathAt::inode(inode);
                self.fs.truncate(&user, path, size).await.map_err(errno)?;
            }
        }
        if change.mode.is_some()
            || change.uid.is_some()
            || change.gid.is_some()
            || change.accessed.is_some()
            || change.modified.is_some()
        {
            // A later sync of earlier writes would move the time again.
            self.publish(inode, None).await?;
            let path = PathAt::inode(inode);
            let time = |time: Option<i64>| time.map_or(SetTime::Now, SetTime::At);
            let changed = self.fs.set_attributes(&user, path, false, |request| {
                request.mode = change.mode.map(|mode| mode & PERMISSION_BITS);
                request.uid = change.uid;
                request.gid = change.gid;
                request.accessed = change.accessed.map(time);
                request.modified = change.modified.map(time);
            });
            let changed = changed.await.map_err(errno)?;
            self.directory_changed(&changed);
            return Ok(self.attributes_reply(&changed));
        }
        Ok(self.attributes_reply(&self.attributes(inode).await?))
    }

    async fn stat_filesystem(&self, request: &Request) -> Answer<Bytes> {
        const BLOCK: u64 = 4096;
        let user = self.user(request);
        let stats = self.fs.stat_filesystem(&user).await.map_err(errno)?;
        let free = stats.free_bytes / BLOCK;
        let mut out = BytesMut::with_capacity(80);
        out.put_u64_ne(stats.capacity_bytes / BLOCK);
        out.put_u64_ne(free);
        out.put_u64_ne(free);
        // The number of files has no limit.
        out.put_u64_ne(0);
        out.put_u64_ne(0);
        out.put_u32_ne(BLOCK as u32);
        out.put_u32_ne(threefs_proto::services::MAX_NAME as u32);
        out.put_u32_ne(BLOCK as u32);
        out.resize(80, 0);
        Ok(out.freeze())
    }

    async fn open_directory(&self, request: &Request, inode: InodeId) -> Answer<Bytes> {
        let user = self.user(request);
        let found = self.attributes(inode).await?;
        let parent = found.directory().map_err(errno)?.parent;
        let handle = self.insert(Handle::Directory(Arc::new(Directory {
            user,
            inode,
            parent,
            listing: tokio::sync::Mutex::default(),
        })));
        let mut out = BytesMut::with_capacity(16);
        out.put_u64_ne(handle);
        out.put_u64_ne(0);
        Ok(out.freeze())
    }

    async fn read_directory(&self, mut body: Body, plus: bool) -> Answer<Bytes> {
        let handle = body.u64()?;
        let mut position = body.u64()?;
        let limit = body.u32()? as usize;
        let directory = match self.handles.read().expect("handle lock").get(&handle) {
            Some(Handle::Directory(directory)) => directory.clone(),
            _ => return Err(Errno::BADF),
        };
        let mut out = BytesMut::with_capacity(limit);
        // Without a node, the kernel does not take the record for a lookup.
        let unnamed = [0; 128];
        let unnamed = plus.then_some(&unnamed[..]);
        for (at, name, inode) in [
            (0, &b"."[..], directory.inode),
            (1, &b".."[..], directory.parent),
        ] {
            if position == at {
                let (node, kind) = (node_id(inode), EntryKind::Directory);
                if !wire::put_dirent(&mut out, limit, unnamed, node, at + 1, kind, name) {
                    return Ok(out.freeze());
                }
                position += 1;
            }
        }
        let blobs = self
            .blob_directory(directory.inode, &directory.user)
            .await?;
        let blobs = blobs.as_ref();
        let mut listing = directory.listing.lock().await;
        if position == 2 {
            // Also after `rewinddir`, which must show new entries.
            *listing = Listing::default();
        }
        loop {
            self.seek(&directory, blobs, &mut listing, position, plus)
                .await?;
            let skip = (position - listing.start) as usize;
            let page = listing.entries.get(skip..).unwrap_or_default();
            if page.is_empty() {
                return Ok(out.freeze());
            }
            for listed in page {
                let entry = &listed.entry;
                let mut head = None;
                if plus {
                    let found = match (blobs, &entry.attributes) {
                        (Some(blobs), _) => self.listed_blob(blobs, directory.inode, listed).await,
                        (None, Some(inode)) => {
                            let inode = self.refresh(inode.clone()).await.ok();
                            inode.map(|inode| self.found_entry(&inode))
                        }
                        (None, None) => None,
                    };
                    head = Some(found.unwrap_or_else(|| Bytes::from_static(&[0; 128])));
                }
                let node = node_id(entry.inode);
                let next = position + 1;
                if !wire::put_dirent(
                    &mut out,
                    limit,
                    head.as_deref(),
                    node,
                    next,
                    entry.kind,
                    &entry.name,
                ) {
                    if let Some(head) = head {
                        self.unsent(&head);
                    }
                    return Ok(out.freeze());
                }
                position = next;
            }
        }
    }

    /// Load the page that contains a position, or an empty one at the end.
    async fn seek(
        &self,
        directory: &Directory,
        blobs: Option<&BlobDirectory<M, S>>,
        listing: &mut Listing,
        position: u64,
        attributes: bool,
    ) -> Answer<()> {
        if listing.marks.is_empty() {
            listing.marks.push((2, Bytes::new()));
            listing.start = 2;
            self.load(directory, blobs, listing, attributes).await?;
        }
        if position < listing.start {
            let index = listing.marks.partition_point(|(at, _)| *at <= position);
            listing.start = listing.marks[index.saturating_sub(1)].0;
            self.load(directory, blobs, listing, attributes).await?;
        }
        loop {
            let end = listing.start + listing.entries.len() as u64;
            if position < end || !listing.more {
                // The directory can have shrunk since.
                if position > end {
                    listing.start = position;
                    listing.entries.clear();
                }
                return Ok(());
            }
            let Some(last) = listing.entries.last() else {
                return Ok(());
            };
            if listing.marks.last().is_some_and(|(at, _)| *at < end) {
                listing.marks.push((end, last.entry.name.clone()));
            }
            listing.start = end;
            self.load(directory, blobs, listing, attributes).await?;
        }
    }

    async fn load(
        &self,
        directory: &Directory,
        blobs: Option<&BlobDirectory<M, S>>,
        listing: &mut Listing,
        attributes: bool,
    ) -> Answer<()> {
        let mark = listing
            .marks
            .iter()
            .rev()
            .find(|(at, _)| *at == listing.start);
        let after = mark.map(|(_, name)| name.clone()).unwrap_or_default();
        if let Some(blobs) = blobs {
            (listing.entries, listing.more) = self.list_blobs(blobs, &after, 256).await?;
            return Ok(());
        }
        let path = PathAt::inode(directory.inode);
        let page = self
            .fs
            .list(&directory.user, path, after, 256, attributes)
            .await
            .map_err(errno)?;
        let plain = |entry| Listed { entry, blob: None };
        listing.entries = page.entries.into_iter().map(plain).collect();
        listing.more = page.more;
        Ok(())
    }
}

pub(super) fn access(flags: u32) -> Answer<Access> {
    match flags & O_ACCMODE {
        0 => Ok(Access::Read),
        1 => Ok(Access::Write),
        2 => Ok(Access::ReadWrite),
        _ => Err(Errno::INVAL),
    }
}
