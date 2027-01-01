//! Directories of blobs in a mount.
//!
//! Each version of a blob is a node of its own, so the kernel never mixes the
//! pages of two versions. All versions of a name show the same inode number.
//! The kernel can only name a node, so a table keeps what it stands for until
//! the kernel forgets it.
//!
//! What a program writes appears when it closes or syncs the file. Until then
//! other files with this name stay as they are. Changing an existing blob
//! copies it. A node whose file was written shows the version that came from
//! that, and its earlier readers fail with `ESTALE`.
//!
//! The kernel reports each close of each copy of a descriptor, also of the
//! copies that a child gets and drops when it starts another program. So a
//! close only publishes if it comes from someone who wrote, or, as long as
//! there is no data, from the process that opened the file.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex};

use bytes::{BufMut, Bytes, BytesMut};
use rustix::io::Errno;
use threefs_core::{InodeId, StatusCode, ThreeFsError, UserInfo};
use threefs_proto::services::{
    EntryKind, FileData, Inode, InodeData, ListedEntry, MetaService, PERMISSION_BITS,
};

use super::ops::{Filesystem, Handle, O_APPEND, O_EXCL, O_TRUNC, S_IFMT, access, errno};
use super::wire::{self, Answer, Body, Request, inode_id};
use crate::fs::{Blob, BlobDirectory, BlobReader, BlobWriter, PutMode};
use crate::store::FileStore;

/// Something the kernel knows and could ask about.
pub(super) struct Node<M, S> {
    lookups: u64,
    known: Known<M, S>,
}

enum Known<M, S> {
    /// Filled when it is first used.
    Directory(Option<BlobDirectory<M, S>>),
    Blob(Arc<Version<M, S>>),
}

/// A name in a directory of blobs.
type Name = (InodeId, Bytes);
type Files<M, S> = HashMap<Name, Vec<Arc<BlobFile<M, S>>>>;

pub(super) struct Blobs<M, S> {
    nodes: Mutex<HashMap<u64, Node<M, S>>>,
    /// Open files, to find the ones that have more than storage does.
    files: Mutex<Files<M, S>>,
}

impl<M, S> Default for Blobs<M, S> {
    fn default() -> Self {
        Self {
            nodes: Mutex::default(),
            files: Mutex::default(),
        }
    }
}

struct Version<M, S> {
    directory: BlobDirectory<M, S>,
    name: Name,
    /// `None` until a new blob is published. The flag says that the blob
    /// changed under this node, so pages in the kernel can be older.
    blob: Mutex<(Option<Blob>, bool)>,
}

impl<M, S> Version<M, S> {
    fn blob(&self) -> Option<Blob> {
        self.blob.lock().expect("blob lock").0.clone()
    }

    fn shows(&self, blob: &Blob) -> bool {
        self.blob().is_some_and(|shown| shown.same_data(blob))
    }

    fn publish(&self, blob: Blob) {
        let mut shown = self.blob.lock().expect("blob lock");
        shown.1 |= shown.0.as_ref().is_some_and(|old| !old.same_data(&blob));
        shown.0 = Some(blob);
    }
}

pub(super) struct BlobFile<M, S> {
    version: Arc<Version<M, S>>,
    /// With the rights of the user who opened it.
    directory: BlobDirectory<M, S>,
    append: bool,
    /// The thread that opened it.
    opener: u32,
    state: tokio::sync::Mutex<State<M, S>>,
}

struct State<M, S> {
    /// The published version that this file has open.
    reader: Option<Arc<BlobReader<M, S>>>,
    /// The next one, from the first change to the next close or sync.
    writer: Option<BlobWriter<M, S>>,
    /// Who wrote to it since the last publication. The kernel gives every
    /// table of descriptors a number, so all threads of a process have the
    /// same one and a child has another. `None` is someone unknown.
    owners: HashSet<Option<u64>>,
    /// The name is gone, so nothing is published any more.
    removed: bool,
    /// A publication failed, and nobody knows what this file contains.
    failed: bool,
}

fn blob_errno(error: ThreeFsError) -> Errno {
    match error.code() {
        StatusCode::VersionMismatch => Errno::STALE,
        _ => errno(error),
    }
}

/// Whether two threads belong to one process, or nobody can tell.
fn same_process(thread: u32, other: u32) -> bool {
    let tasks = format!("/proc/{thread}/task");
    thread == other
        || [thread, other].contains(&0)
        || !Path::new(&tasks).exists()
        || Path::new(&format!("{tasks}/{other}")).exists()
}

pub(super) fn is_blob(node: u64) -> bool {
    node >> 63 != 0
}

impl<M, S> BlobFile<M, S>
where
    M: MetaService + Send + Sync + 'static,
    S: FileStore + 'static,
{
    /// Start a new version from the first `limit` bytes of the open one.
    async fn change<'a>(
        &self,
        state: &'a mut State<M, S>,
        limit: u64,
    ) -> Answer<&'a mut BlobWriter<M, S>> {
        if state.failed {
            return Err(Errno::IO);
        }
        if state.writer.is_none() {
            let reader = state.reader.as_ref().ok_or(Errno::IO)?;
            let writer = self.directory.revise(reader, limit).await;
            state.writer = Some(writer.map_err(blob_errno)?);
        }
        Ok(state.writer.as_mut().expect("just made"))
    }

    async fn publish(&self, state: &mut State<M, S>) -> Answer<()> {
        if state.removed {
            return Ok(());
        }
        if state.failed {
            return Err(Errno::IO);
        }
        state.owners.clear();
        let Some(writer) = state.writer.take() else {
            return Ok(());
        };
        match writer.commit().await {
            Ok(blob) => {
                let reader = self.directory.reader(&self.version.name.1, blob.clone());
                state.reader = Some(Arc::new(reader));
                self.version.publish(blob);
                Ok(())
            }
            Err(error) => {
                state.failed = true;
                state.reader = None;
                Err(blob_errno(error))
            }
        }
    }

    async fn read(&self, offset: u64, len: usize) -> Answer<Bytes> {
        let mut state = self.state.lock().await;
        if let Some(writer) = &mut state.writer {
            return writer.read_at(offset, len).await.map_err(blob_errno);
        }
        let reader = state.reader.clone().ok_or(Errno::IO)?;
        drop(state);
        if !self.version.shows(reader.blob()) {
            return Err(Errno::STALE);
        }
        reader.read_at(offset, len).await.map_err(blob_errno)
    }

    /// A copy of the descriptor was closed. The last one is not special here,
    /// because the kernel announces it later, when nobody waits for errors.
    async fn flush(&self, owner: u64, thread: u32) -> Answer<()> {
        let mut state = self.state.lock().await;
        let owners = &state.owners;
        let ends = if owners.is_empty() {
            state.writer.is_none() || same_process(self.opener, thread)
        } else {
            owners.contains(&Some(owner)) || owners.contains(&None)
        };
        if ends {
            self.publish(&mut state).await
        } else {
            Ok(())
        }
    }

    async fn write(&self, offset: u64, data: Bytes, owner: Option<u64>) -> Answer<()> {
        let mut state = self.state.lock().await;
        state.owners.insert(owner);
        let writer = self.change(&mut state, u64::MAX).await?;
        let offset = if self.append { writer.length() } else { offset };
        writer.write_at(offset, data).await.map_err(blob_errno)
    }

    async fn truncate(&self, state: &mut State<M, S>, length: u64) -> Answer<()> {
        let now = match (&state.writer, &state.reader) {
            (Some(writer), _) => writer.length(),
            (None, Some(reader)) => reader.blob().length,
            (None, None) => return Err(Errno::IO),
        };
        if now == length {
            return Ok(());
        }
        let writer = self.change(state, length).await?;
        writer.set_length(length).await.map_err(blob_errno)
    }

    async fn close(&self) -> Answer<()> {
        let mut state = self.state.lock().await;
        if state.removed
            && let Some(writer) = state.writer.take()
        {
            // The chunks that stay after a failure belong to no blob. A
            // sweep of the directory finds them.
            let _ = writer.abort().await;
        }
        self.publish(&mut state).await
    }
}

/// A blob as the inode that a mount shows. Whoever may use the directory may
/// use the file in the same way.
fn as_inode<M, S>(
    directory: &BlobDirectory<M, S>,
    name: &[u8],
    (length, modified): (u64, i64),
    links: u32,
) -> Answer<Inode>
where
    M: MetaService + Send,
    S: FileStore + 'static,
{
    let parent = directory.inode();
    let layout = parent.directory().map_err(errno)?.layout.clone();
    let mut acl = parent.acl;
    acl.mode = [6, 3, 0]
        .into_iter()
        .map(|shift| (acl.mode >> shift & 7, shift))
        .filter(|(rights, _)| rights & 1 != 0)
        .map(|(rights, shift)| (rights & 6) << shift)
        .sum();
    Ok(Inode {
        id: InodeId(directory.inode_number(name)),
        acl,
        links,
        accessed: modified,
        modified,
        changed: modified,
        data: InodeData::File(FileData {
            length,
            truncate_version: 0,
            lazy_length: false,
            layout,
        }),
    })
}

impl<M, S> Filesystem<M, S>
where
    M: MetaService + Send + Sync + 'static,
    S: FileStore + 'static,
{
    /// The kernel learns of a node through a reply that is about to be sent.
    pub(super) fn found(&self, inode: &Inode) {
        if inode.holds_blobs() {
            let mut nodes = self.blobs.nodes.lock().expect("node lock");
            let node = nodes.entry(wire::node_id(inode.id)).or_insert(Node {
                lookups: 0,
                known: Known::Directory(None),
            });
            node.lookups += 1;
            if let Known::Directory(Some(directory)) = &node.known {
                directory.notice(inode.clone());
            }
        }
    }

    pub(super) fn forget(&self, request: &Request) -> Answer<()> {
        let mut body = request.body.clone();
        let mut nodes = self.blobs.nodes.lock().expect("node lock");
        let mut forget = |id: u64, count: u64| {
            if let Some(node) = nodes.get_mut(&id) {
                node.lookups = node.lookups.saturating_sub(count);
                if node.lookups == 0 {
                    nodes.remove(&id);
                }
            }
        };
        if request.opcode == wire::FORGET {
            forget(request.node, body.u64()?);
        } else {
            let count = body.u32()?;
            body.skip(4)?;
            for _ in 0..count {
                forget(body.u64()?, body.u64()?);
            }
        }
        Ok(())
    }

    /// `None` for a directory that the metadata service lists.
    pub(super) async fn blob_directory(
        &self,
        inode: InodeId,
        user: &UserInfo,
    ) -> Answer<Option<BlobDirectory<M, S>>> {
        let id = wire::node_id(inode);
        match self.blobs.nodes.lock().expect("node lock").get(&id) {
            Some(Node {
                known: Known::Directory(directory),
                ..
            }) => {
                if let Some(directory) = directory {
                    return Ok(Some(directory.for_user(user)));
                }
            }
            _ => return Ok(None),
        }
        let inode = self.attributes(inode).await?;
        let made = self.fs.blob_directory_of(user, inode).await;
        let made = made.map_err(errno)?;
        let mut nodes = self.blobs.nodes.lock().expect("node lock");
        if let Some(Node {
            known: Known::Directory(directory),
            ..
        }) = nodes.get_mut(&id)
        {
            // Everyone shares the first one.
            return Ok(Some(directory.get_or_insert(made).for_user(user)));
        }
        Ok(Some(made))
    }

    /// Rights can have changed.
    pub(super) fn directory_changed(&self, inode: &Inode) {
        let nodes = self.blobs.nodes.lock().expect("node lock");
        if let Some(Node {
            known: Known::Directory(Some(directory)),
            ..
        }) = nodes.get(&wire::node_id(inode.id))
        {
            directory.notice(inode.clone());
        }
    }

    fn version(&self, node: u64) -> Answer<Arc<Version<M, S>>> {
        match self.blobs.nodes.lock().expect("node lock").get(&node) {
            Some(Node {
                known: Known::Blob(version),
                ..
            }) => Ok(version.clone()),
            _ => Err(Errno::STALE),
        }
    }

    /// The node for a version. This counts as one lookup by the kernel.
    fn found_blob(
        &self,
        directory: &BlobDirectory<M, S>,
        name: &Name,
        number: u64,
        blob: Option<Blob>,
    ) -> Arc<Version<M, S>> {
        let mut nodes = self.blobs.nodes.lock().expect("node lock");
        let node = nodes.entry(number).or_insert_with(|| Node {
            lookups: 0,
            known: Known::Blob(Arc::new(Version {
                directory: directory.clone(),
                name: name.clone(),
                blob: Mutex::default(),
            })),
        });
        node.lookups += 1;
        let Known::Blob(version) = &node.known else {
            unreachable!("numbers of blobs have the top bit");
        };
        if let Some(blob) = blob {
            version.publish(blob);
        }
        version.clone()
    }

    fn open_files(&self, name: &Name) -> Vec<Arc<BlobFile<M, S>>> {
        let files = self.blobs.files.lock().expect("file lock");
        files.get(name).cloned().unwrap_or_default()
    }

    /// Length and time of what a file of this node wrote and did not publish.
    async fn unpublished(&self, version: &Arc<Version<M, S>>) -> Option<(u64, i64)> {
        for file in self.open_files(&version.name).iter().rev() {
            if Arc::ptr_eq(&file.version, version)
                && let Some(writer) = &file.state.lock().await.writer
            {
                return Some((writer.length(), writer.modified()));
            }
        }
        None
    }

    async fn blob_attributes(&self, version: &Arc<Version<M, S>>) -> Answer<Inode> {
        let (directory, name) = (&version.directory, &version.name.1);
        if let Some(state) = self.unpublished(version).await {
            return as_inode(directory, name, state, 1);
        }
        let found = directory.look(name).await.map_err(errno)?;
        if let Some(blob) = found.filter(|found| version.shows(found)) {
            let state = (blob.length, blob.modified);
            version.publish(blob);
            return as_inode(directory, name, state, 1);
        }
        // A path leads elsewhere now, and `ESTALE` makes the kernel find out.
        // A file that is still open keeps what it was.
        let open = self.open_files(&version.name);
        let open = open.iter().any(|file| Arc::ptr_eq(&file.version, version));
        let blob = version.blob().filter(|_| open).ok_or(Errno::STALE)?;
        as_inode(directory, name, (blob.length, blob.modified), 0)
    }

    async fn blob_entry(
        &self,
        directory: &BlobDirectory<M, S>,
        name: Name,
        blob: Blob,
    ) -> Answer<Bytes> {
        let number = directory.version_number(&name.1, &blob);
        let state = (blob.length, blob.modified);
        let version = self.found_blob(directory, &name, number, Some(blob));
        let state = self.unpublished(&version).await.unwrap_or(state);
        let inode = as_inode(directory, &name.1, state, 1)?;
        Ok(self.entry_reply(number, &inode, true))
    }

    fn insert_blob(
        &self,
        directory: BlobDirectory<M, S>,
        version: Arc<Version<M, S>>,
        (flags, opener): (u32, u32),
        reader: Option<BlobReader<M, S>>,
        writer: Option<BlobWriter<M, S>>,
    ) -> Bytes {
        let writes = access(flags).is_ok_and(|access| access.writes());
        let keep = !writes && !version.blob.lock().expect("blob lock").1;
        let file = Arc::new(BlobFile {
            append: flags & O_APPEND != 0,
            opener,
            directory,
            version,
            state: tokio::sync::Mutex::new(State {
                reader: reader.map(Arc::new),
                writer,
                owners: HashSet::new(),
                removed: false,
                failed: false,
            }),
        });
        let mut files = self.blobs.files.lock().expect("file lock");
        let name = file.version.name.clone();
        files.entry(name).or_default().push(file.clone());
        drop(files);
        let handle = self.insert(Handle::Blob(file));
        let mut extra = 0;
        if writes {
            // Pages would mix with those of readers of the old version.
            extra |= wire::FOPEN_DIRECT_IO;
        }
        if keep {
            extra |= wire::FOPEN_KEEP_CACHE;
        }
        self.open_reply(handle, extra)
    }

    async fn open_blob(&self, request: &Request, flags: u32) -> Answer<Bytes> {
        let version = self.version(request.node)?;
        let directory = version.directory.for_user(&self.user(request));
        let name = version.name.1.clone();
        let opener = request.pid;
        if flags & O_TRUNC != 0 && access(flags)?.writes() {
            let writer = directory.begin(&name, PutMode::Replace).await;
            let writer = writer.map_err(blob_errno)?;
            return Ok(self.insert_blob(directory, version, (flags, opener), None, Some(writer)));
        }
        let reader = match directory.open(&name).await {
            Ok(reader) if version.shows(reader.blob()) => reader,
            // The kernel looks the name up again and comes back.
            Ok(_) => return Err(Errno::STALE),
            Err(error) if error.code() == StatusCode::NotFound => return Err(Errno::STALE),
            Err(error) => return Err(blob_errno(error)),
        };
        Ok(self.insert_blob(directory, version, (flags, opener), Some(reader), None))
    }

    async fn create_blob(
        &self,
        directory: BlobDirectory<M, S>,
        name: Name,
        (flags, opener): (u32, u32),
    ) -> Answer<Bytes> {
        let mut reader = None;
        if flags & O_EXCL != 0 {
            // Of two who create the same name, one has to fail right here.
            let empty = directory.put(&name.1, Bytes::new(), PutMode::Create).await;
            let blob = empty.map_err(blob_errno)?;
            reader = Some(directory.reader(&name.1, blob));
        } else if flags & O_TRUNC == 0 {
            match directory.open(&name.1).await {
                Ok(found) => reader = Some(found),
                Err(error) if error.code() == StatusCode::NotFound => {}
                Err(error) => return Err(blob_errno(error)),
            }
        }
        if let Some(reader) = reader {
            let blob = reader.blob().clone();
            let number = directory.version_number(&name.1, &blob);
            let entry = self.blob_entry(&directory, name, blob).await?;
            let version = self.version(number)?;
            let open = self.insert_blob(directory, version, (flags, opener), Some(reader), None);
            return Ok([entry, open].concat().into());
        }
        let writer = directory.begin(&name.1, PutMode::Replace).await;
        let writer = writer.map_err(blob_errno)?;
        let number = writer.version_number();
        let version = self.found_blob(&directory, &name, number, None);
        let inode = as_inode(&directory, &name.1, (0, writer.modified()), 1)?;
        // No other path leads to it before it is closed.
        let entry = self.entry_reply(number, &inode, false);
        let open = self.insert_blob(directory, version, (flags, opener), None, Some(writer));
        Ok([entry, open].concat().into())
    }

    fn blob_file(&self, handle: u64) -> Answer<Arc<BlobFile<M, S>>> {
        match self.handles.read().expect("handle lock").get(&handle) {
            Some(Handle::Blob(file)) => Ok(file.clone()),
            _ => Err(Errno::BADF),
        }
    }

    pub(super) async fn release_blob(&self, file: &Arc<BlobFile<M, S>>) -> Answer<()> {
        let closed = file.close().await;
        let mut files = self.blobs.files.lock().expect("file lock");
        let name = &file.version.name;
        if let Some(open) = files.get_mut(name) {
            open.retain(|other| !Arc::ptr_eq(file, other));
            if open.is_empty() {
                files.remove(name);
            }
        }
        closed
    }

    async fn remove_blob(&self, directory: &BlobDirectory<M, S>, name: Name) -> Answer<()> {
        let removed = directory.remove(&name.1).await;
        let missing = |error: &ThreeFsError| error.code() == StatusCode::NotFound;
        if let Err(error) = &removed
            && !missing(error)
        {
            return removed.map_err(blob_errno);
        }
        let mut writing = false;
        for file in self.open_files(&name) {
            let mut state = file.state.lock().await;
            state.removed = true;
            writing |= state.writer.is_some();
        }
        // A new file that is still being written had this name here.
        if writing {
            return Ok(());
        }
        removed.map_err(blob_errno)
    }

    /// Requests whose node is a blob. `None` for those that treat all alike.
    pub(super) async fn serve_blob(
        &self,
        request: &Request,
        mut body: Body,
    ) -> Option<Answer<Bytes>> {
        Some(match request.opcode {
            wire::GETATTR => self.show_blob(request.node).await,
            wire::SETATTR => self.set_blob_attributes(request, body).await,
            wire::OPEN => match body.u32() {
                Ok(flags) => self.open_blob(request, flags).await,
                Err(error) => Err(error),
            },
            wire::READ | wire::WRITE | wire::FLUSH | wire::FSYNC | wire::RELEASE => {
                self.use_blob(request, body).await
            }
            wire::READLINK => Err(Errno::INVAL),
            _ => return None,
        })
    }

    async fn show_blob(&self, node: u64) -> Answer<Bytes> {
        let inode = self.blob_attributes(&self.version(node)?).await?;
        Ok(self.attributes_reply(&inode))
    }

    async fn use_blob(&self, request: &Request, mut body: Body) -> Answer<Bytes> {
        let handle = body.u64()?;
        let file = self.blob_file(handle)?;
        match request.opcode {
            wire::READ => {
                let offset = body.u64()?;
                file.read(offset, body.u32()? as usize).await
            }
            wire::WRITE => {
                let offset = body.u64()?;
                let len = body.u32()?;
                let known = body.u32()? & wire::WRITE_LOCKOWNER != 0;
                let number = body.u64()?;
                let owner = known.then_some(number);
                body.skip(8)?;
                file.write(offset, body.take(len as usize)?, owner).await?;
                let mut out = BytesMut::with_capacity(8);
                out.put_u32_ne(len);
                out.put_u32_ne(0);
                Ok(out.freeze())
            }
            wire::RELEASE => {
                self.take(handle);
                self.release_blob(&file).await.map(|()| Bytes::new())
            }
            // Close waits for this and reports its error.
            wire::FLUSH => {
                body.skip(8)?;
                let flushed = file.flush(body.u64()?, request.pid).await;
                flushed.map(|()| Bytes::new())
            }
            _ => {
                let mut state = file.state.lock().await;
                file.publish(&mut state).await.map(|()| Bytes::new())
            }
        }
    }

    async fn set_blob_attributes(&self, request: &Request, body: Body) -> Answer<Bytes> {
        let change = wire::Change::read(body)?;
        let version = self.version(request.node)?;
        let name = &version.name.1;
        let present = self.blob_attributes(&version).await?;
        let acl = &present.acl;
        // Only the directory has an owner and a mode.
        if change
            .mode
            .is_some_and(|mode| mode & PERMISSION_BITS != acl.mode)
            || change.uid.is_some_and(|uid| uid != acl.uid)
            || change.gid.is_some_and(|gid| gid != acl.gid)
        {
            return Err(Errno::PERM);
        }
        // A change belongs to the unpublished data, if there is any.
        let mut writing = None;
        for file in self.open_files(&version.name) {
            if Arc::ptr_eq(&file.version, &version) && file.state.lock().await.writer.is_some() {
                writing = Some(file);
            }
        }
        let directory = version.directory.for_user(&self.user(request));
        if let Some(length) = change.size {
            let file = match change.handle {
                Some(handle) => Some(self.blob_file(handle)?),
                None => writing.clone(),
            };
            if let Some(file) = file {
                let mut state = file.state.lock().await;
                file.truncate(&mut state, length).await?;
                if state.writer.is_some() {
                    drop(state);
                    writing = Some(file);
                }
            } else {
                let reader = directory.open(name).await.map_err(blob_errno)?;
                if !version.shows(reader.blob()) {
                    return Err(Errno::STALE);
                }
                let file = BlobFile {
                    version: version.clone(),
                    directory: directory.clone(),
                    append: false,
                    opener: request.pid,
                    state: tokio::sync::Mutex::new(State {
                        reader: Some(Arc::new(reader)),
                        writer: None,
                        owners: HashSet::new(),
                        removed: false,
                        failed: false,
                    }),
                };
                let mut state = file.state.lock().await;
                file.truncate(&mut state, length).await?;
                file.publish(&mut state).await?;
            }
        }
        // There is no time of the last access.
        if let Some(modified) = change.modified {
            let modified = modified.unwrap_or_else(crate::fs::now);
            let mut set = false;
            if let Some(file) = writing
                && let Some(writer) = &mut file.state.lock().await.writer
            {
                writer.set_modified(modified);
                set = true;
            }
            if !set {
                let blob = directory.set_modified(name, modified).await;
                let blob = blob.map_err(blob_errno)?;
                if version.shows(&blob) {
                    version.publish(blob);
                }
            }
        }
        self.show_blob(request.node).await
    }

    /// Requests that name an entry of a directory. `None` if neither it nor
    /// the other node in the request has to do with blobs.
    pub(super) async fn serve_names(
        &self,
        request: &Request,
        mut body: Body,
    ) -> Answer<Option<Bytes>> {
        let parent = inode_id(request.node);
        let user = self.user(request);
        let directory = self.blob_directory(parent, &user).await?;
        match request.opcode {
            wire::RENAME | wire::RENAME2 => {
                let target = inode_id(body.u64()?);
                let blobs = directory.is_some()
                    || target != parent && self.blob_directory(target, &user).await?.is_some();
                // `mv` copies the file then.
                return if blobs { Err(Errno::XDEV) } else { Ok(None) };
            }
            wire::LINK if is_blob(body.u64()?) => return Err(Errno::PERM),
            _ => {}
        }
        let Some(directory) = directory else {
            return Ok(None);
        };
        let reply = match request.opcode {
            wire::LOOKUP => {
                let name = body.name()?;
                match directory.stat(&name).await.map_err(errno)? {
                    Some(blob) => self.blob_entry(&directory, (parent, name), blob).await?,
                    None if self.options.negative_timeout.is_zero() => return Err(Errno::NOENT),
                    None => self.missing_entry(),
                }
            }
            wire::CREATE => {
                let flags = body.u32()?;
                body.skip(12)?;
                let name = (parent, body.name()?);
                self.create_blob(directory, name, (flags, request.pid))
                    .await?
            }
            wire::MKNOD => {
                let kind = body.u32()? & S_IFMT;
                body.skip(12)?;
                if kind != 0 && kind != 0o100_000 {
                    return Err(Errno::PERM);
                }
                let name = body.name()?;
                let made = directory.put(&name, Bytes::new(), PutMode::Create).await;
                let made = made.map_err(blob_errno)?;
                self.blob_entry(&directory, (parent, name), made).await?
            }
            wire::UNLINK => {
                self.remove_blob(&directory, (parent, body.name()?)).await?;
                Bytes::new()
            }
            wire::RMDIR => return Err(Errno::NOTDIR),
            // Directories, symlinks and hard links.
            _ => return Err(Errno::PERM),
        };
        Ok(Some(reply))
    }

    /// Entries for a listing, which count as lookups once they are sent.
    pub(super) async fn list_blobs(
        &self,
        directory: &BlobDirectory<M, S>,
        after: &[u8],
        limit: usize,
    ) -> Answer<(Vec<Listed>, bool)> {
        let page = directory.list(after, limit).await.map_err(errno)?;
        let mut entries = Vec::with_capacity(page.entries.len());
        for (name, blob) in page.entries {
            let inode = as_inode(directory, &name, (blob.length, blob.modified), 1)?;
            entries.push(Listed {
                entry: ListedEntry {
                    inode: inode.id,
                    kind: EntryKind::File,
                    attributes: Some(inode),
                    name,
                },
                blob: Some(blob),
            });
        }
        Ok((entries, page.more))
    }

    /// The first part of a `readdirplus` record.
    pub(super) async fn listed_blob(
        &self,
        directory: &BlobDirectory<M, S>,
        parent: InodeId,
        listed: &Listed,
    ) -> Option<Bytes> {
        let blob = listed.blob.clone()?;
        let name = (parent, listed.entry.name.clone());
        self.blob_entry(directory, name, blob).await.ok()
    }

    /// A record that did not fit was never sent.
    pub(super) fn unsent(&self, entry: &[u8]) {
        let node = u64::from_ne_bytes(entry[..8].try_into().expect("8 bytes"));
        let mut nodes = self.blobs.nodes.lock().expect("node lock");
        if let Some(found) = nodes.get_mut(&node) {
            found.lookups -= 1;
            if found.lookups == 0 {
                nodes.remove(&node);
            }
        }
    }
}

/// An entry of a listing, with the blob if it is one.
pub(super) struct Listed {
    pub entry: ListedEntry,
    pub blob: Option<Blob>,
}
