//! Files that only storage knows. The metadata service has the directory, and
//! never hears of what is in it, so it does not limit how fast files appear.
//!
//! A blob is one *head* chunk, and *parts* if it is too large for one chunk.
//! The head holds the attributes and the first bytes. Putting a small blob
//! therefore is one update of one chunk. Parts are named after a stamp that
//! only their head knows, and are written first. Replacing the head publishes
//! all of them at once.
//!
//! ```text
//! head id  0x30 directory[8] name
//! part id  0x31 directory[8] stamp[16] index[4]
//! head     "3BD\x01" chunk-size[4] length[8] modified[8] stamp[16] crc32c[4] data...
//! ```
//!
//! The name selects the chain of a head from the stripe of the directory, and
//! the stamp those of the parts. Both are persistent choices.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use threefs_core::{
    ChainId, ChunkId, ChunkVer, InodeId, Result, StatusCode, ThreeFsError, UserInfo, crc32c,
};
use threefs_proto::services::{Access, IMMUTABLE, Inode, MetaService, PathAt};
use threefs_storage::ReadRange;

use super::data::{ChainTables, stripe};
use super::{FsClient, now};
use crate::codec::{corrupt, invalid};
use crate::placement::{blob_number, blob_slot, part_slot};
use crate::stamp::{Stamp, Stamper, Started, system_clock};
use crate::store::{Decision, Expect, Fetch, FileStore, Task, Versioned, fetch, join_all};

const HEAD: u8 = 0x30;
const PART: u8 = 0x31;
const MAGIC: &[u8; 4] = b"3BD\x01";
const HEAD_BYTES: usize = 44;
const MAX_NAME: usize = 255;
/// Read together with the attributes when a blob is opened.
const FIRST_READ: usize = 64 << 10;
const ATTEMPTS: usize = 16;
/// How long to trust an earlier look at the directory. Together with the time
/// for which a storage call is repeated, this has to stay below the removal
/// delay of the metadata service. A later file would remain without directory.
const CONFIRM: Duration = Duration::from_secs(30);
/// Parts without a head are only removed when they are this old. A put that
/// takes half as long fails.
const ORPHAN_GRACE: Duration = Duration::from_secs(48 * 3600);
const PAGE: usize = 1024;

/// Attributes of one version of a blob. It never changes in place.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Blob {
    pub length: u64,
    /// Microseconds since the Unix epoch, on the clock of the writer.
    pub modified: i64,
    stamp: Stamp,
    chunk: u32,
    version: ChunkVer,
}

impl Blob {
    /// Bytes of data that the head can hold.
    fn inline(&self) -> u64 {
        u64::from(self.chunk) - HEAD_BYTES as u64
    }

    fn parts(&self) -> u32 {
        let rest = self.length.saturating_sub(self.inline());
        rest.div_ceil(self.chunk.into()) as u32
    }

    fn encode(&self, data: &[u8]) -> Bytes {
        let mut out = BytesMut::with_capacity(HEAD_BYTES + data.len());
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&self.chunk.to_be_bytes());
        out.extend_from_slice(&self.length.to_be_bytes());
        out.extend_from_slice(&self.modified.to_be_bytes());
        out.extend_from_slice(&self.stamp.0);
        let crc = crc32c(&out);
        out.extend_from_slice(&crc.to_be_bytes());
        out.extend_from_slice(data);
        out.freeze()
    }

    fn decode(found: &Versioned) -> Result<Self> {
        let bad = || corrupt("malformed head of a blob");
        let head: &[u8; HEAD_BYTES] = found.data.first_chunk().ok_or_else(bad)?;
        let word = |at: usize| u32::from_be_bytes(head[at..at + 4].try_into().expect("4 bytes"));
        let long = |at: usize| u64::from_be_bytes(head[at..at + 8].try_into().expect("8 bytes"));
        let blob = Self {
            chunk: word(4),
            length: long(8),
            modified: long(16) as i64,
            stamp: Stamp(head[24..40].try_into().expect("16 bytes")),
            version: found.version,
        };
        let limit = u64::from(blob.chunk) * u64::from(u32::MAX);
        if head[..4] != MAGIC[..]
            || word(40) != crc32c(&head[..40])
            || blob.chunk as usize <= HEAD_BYTES
            || blob.length > limit
        {
            return Err(bad());
        }
        Ok(blob)
    }
}

/// What a put does about a blob that exists.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PutMode {
    /// Fail with `AlreadyExists`.
    Create,
    Replace,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlobPage {
    /// In the order of their names.
    pub entries: Vec<(Bytes, Blob)>,
    pub more: bool,
}

fn moved_on() -> ThreeFsError {
    ThreeFsError::new(
        StatusCode::VersionMismatch,
        "the blob was replaced or removed",
    )
}

fn check_name(name: &[u8]) -> Result<()> {
    if name.is_empty() || name == b"." || name == b".." || name.contains(&b'/') || name.contains(&0)
    {
        return Err(invalid("not a valid file name"));
    }
    if name.len() > MAX_NAME {
        return Err(ThreeFsError::new(
            StatusCode::NameTooLong,
            "file name is too long",
        ));
    }
    Ok(())
}

fn head_prefix(directory: InodeId) -> Vec<u8> {
    [&[HEAD], &directory.get().to_be_bytes()[..]].concat()
}

fn part_prefix(directory: InodeId) -> Vec<u8> {
    [&[PART], &directory.get().to_be_bytes()[..]].concat()
}

fn distinct(chains: &[ChainId]) -> BTreeSet<ChainId> {
    chains.iter().copied().collect()
}

/// Whether any blob exists in this directory.
pub(super) async fn any<S: FileStore>(
    store: &S,
    tables: &ChainTables,
    limit: usize,
    directory: &Inode,
) -> Result<bool> {
    let chains = stripe(&directory.directory()?.layout, tables).await?;
    let mut tasks: Vec<Task<'_, _>> = Vec::new();
    for chain in distinct(&chains) {
        tasks.push(Box::pin(store.list(
            chain,
            head_prefix(directory.id),
            None,
            1,
        )));
    }
    let mut found = false;
    for ids in join_all(limit, tasks).await {
        found |= !ids?.is_empty();
    }
    Ok(found)
}

/// Remove everything in a directory that has no name any more.
pub(super) async fn remove_all<S: FileStore>(
    store: &S,
    tables: &ChainTables,
    limit: usize,
    directory: &Inode,
) -> Result<()> {
    let chains = stripe(&directory.directory()?.layout, tables).await?;
    // Heads first, so that nobody finds one without its parts.
    for prefix in [head_prefix(directory.id), part_prefix(directory.id)] {
        for chain in distinct(&chains) {
            loop {
                let ids = store.list(chain, prefix.clone(), None, PAGE).await?;
                let last = ids.len() < PAGE;
                discard(
                    store,
                    limit,
                    ids.into_iter().map(|id| (chain, id)).collect(),
                )
                .await?;
                if last {
                    break;
                }
            }
        }
    }
    Ok(())
}

async fn discard<S: FileStore>(
    store: &S,
    limit: usize,
    chunks: Vec<(ChainId, ChunkId)>,
) -> Result<()> {
    let mut tasks: Vec<Task<'_, _>> = Vec::with_capacity(chunks.len());
    for (chain, id) in chunks {
        tasks.push(Box::pin(store.discard(chain, id)));
    }
    join_all(limit, tasks).await.into_iter().collect()
}

struct Seen {
    inode: Inode,
    at: Instant,
}

/// A directory whose inode [holds blobs](Inode::holds_blobs), as one user.
/// Rights come from the directory alone, and are checked by this client.
pub struct BlobDirectory<M, S> {
    fs: FsClient<M, S>,
    user: UserInfo,
    id: InodeId,
    chunk: u32,
    chains: Vec<ChainId>,
    stamper: Stamper,
    seen: Mutex<Seen>,
}

impl<M: MetaService + Send, S: FileStore + 'static> FsClient<M, S> {
    /// Open a directory that was made with `blobs`.
    pub async fn blob_directory(
        &self,
        user: &UserInfo,
        path: PathAt,
    ) -> Result<BlobDirectory<M, S>> {
        let inode = self.stat(user, path, true).await?;
        self.blob_directory_of(user, inode).await
    }

    /// Like [`Self::blob_directory`], with an inode received a moment ago.
    pub async fn blob_directory_of(
        &self,
        user: &UserInfo,
        inode: Inode,
    ) -> Result<BlobDirectory<M, S>> {
        let layout = &inode.directory()?.layout;
        if !inode.holds_blobs() {
            return Err(invalid("an ordinary directory"));
        }
        if layout.chunk_size as usize <= HEAD_BYTES {
            return Err(invalid("chunks are too small for blobs"));
        }
        Ok(BlobDirectory {
            user: user.clone(),
            id: inode.id,
            chunk: layout.chunk_size,
            chains: stripe(layout, &self.0.tables).await?,
            stamper: Stamper::new(self.0.client, system_clock()),
            seen: Mutex::new(Seen {
                inode,
                at: Instant::now(),
            }),
            fs: self.clone(),
        })
    }
}

impl<M: MetaService + Send, S: FileStore + 'static> BlobDirectory<M, S> {
    fn store(&self) -> &Arc<S> {
        &self.fs.0.store
    }

    fn limit(&self) -> usize {
        self.fs.0.config.concurrency
    }

    fn inode(&self) -> Inode {
        self.seen.lock().expect("directory lock").inode.clone()
    }

    /// A number for `stat`. It depends on the directory and the name alone, and
    /// is never that of an inode in the metadata service. Two names share one
    /// with a probability of 1 in 2^63.
    #[must_use]
    pub fn inode_number(&self, name: &[u8]) -> u64 {
        blob_number(self.id.get(), name)
    }

    /// Look at the directory again if the last time is too long ago.
    async fn check(&self, access: &[Access]) -> Result<()> {
        let old = self.seen.lock().expect("directory lock").at.elapsed() > CONFIRM;
        if old {
            let at = Instant::now();
            let found = self.fs.stat_inodes(vec![self.id]).await?.pop().flatten();
            let inode = found.filter(|inode| inode.links > 0);
            let inode = inode.ok_or_else(|| {
                ThreeFsError::new(StatusCode::NotFound, "the directory was removed")
            })?;
            *self.seen.lock().expect("directory lock") = Seen { inode, at };
        }
        let inode = self.inode();
        for &access in access {
            inode.acl.check(&self.user, access)?;
        }
        if access.contains(&Access::Write) && inode.acl.iflags & IMMUTABLE != 0 {
            return Err(ThreeFsError::new(
                StatusCode::PermissionDenied,
                "the directory is immutable",
            ));
        }
        Ok(())
    }

    fn head(&self, name: &[u8]) -> (ChainId, ChunkId) {
        let slot = blob_slot(self.id.get(), name, self.chains.len());
        let id = [&head_prefix(self.id)[..], name].concat();
        (self.chains[slot], ChunkId::new(id))
    }

    fn part(&self, stamp: Stamp, index: u32) -> (ChainId, ChunkId) {
        let slot = part_slot(&stamp.0, index, self.chains.len());
        let id = [&part_prefix(self.id)[..], &stamp.0, &index.to_be_bytes()].concat();
        (self.chains[slot], ChunkId::new(id))
    }

    async fn read_heads(&self, names: &[Bytes], len: usize) -> Vec<Result<Option<Versioned>>> {
        let reads: Vec<_> = names
            .iter()
            .map(|name| {
                let (chain, id) = self.head(name);
                let (offset, len) = (0, len as u32);
                Fetch {
                    chain,
                    range: ReadRange { id, offset, len },
                }
            })
            .collect();
        fetch(&**self.store(), self.limit(), &reads).await
    }

    async fn find(&self, name: &[u8]) -> Result<Option<Blob>> {
        let names = [Bytes::copy_from_slice(name)];
        let found = self.read_heads(&names, HEAD_BYTES).await.remove(0)?;
        found.map(|found| Blob::decode(&found)).transpose()
    }

    /// `None` if there is no such blob.
    pub async fn stat(&self, name: &[u8]) -> Result<Option<Blob>> {
        check_name(name)?;
        self.check(&[Access::Execute]).await?;
        self.find(name).await
    }

    /// Open the present version for reading.
    pub async fn open(&self, name: &[u8]) -> Result<BlobReader<'_, M, S>> {
        check_name(name)?;
        self.check(&[Access::Execute, Access::Read]).await?;
        let name = Bytes::copy_from_slice(name);
        let len = FIRST_READ.min(self.chunk as usize);
        let found = self.read_heads(std::slice::from_ref(&name), len).await;
        let found = found.into_iter().next().expect("one read")?;
        let found = found
            .ok_or_else(|| ThreeFsError::new(StatusCode::NotFound, "no such file in storage"))?;
        Ok(BlobReader {
            blob: Blob::decode(&found)?,
            first: found.data.slice(HEAD_BYTES..),
            directory: self,
            name,
        })
    }

    /// Start a new blob or a new version. Nobody sees it before the commit.
    pub async fn begin(&self, name: &[u8], mode: PutMode) -> Result<BlobWriter<'_, M, S>> {
        check_name(name)?;
        self.check(&[Access::Execute, Access::Write]).await?;
        if mode == PutMode::Create && self.find(name).await?.is_some() {
            return Err(exists());
        }
        Ok(BlobWriter {
            directory: self,
            name: Bytes::copy_from_slice(name),
            mode,
            stamp: self.stamper.next(),
            started: self.stamper.start(),
            first: BytesMut::new(),
            parts: BTreeMap::new(),
            length: 0,
        })
    }

    /// Store a whole blob.
    pub async fn put(&self, name: &[u8], data: Bytes, mode: PutMode) -> Result<Blob> {
        check_name(name)?;
        self.check(&[Access::Execute, Access::Write]).await?;
        let mut writer = BlobWriter {
            directory: self,
            name: Bytes::copy_from_slice(name),
            mode,
            stamp: self.stamper.next(),
            started: self.stamper.start(),
            first: BytesMut::new(),
            parts: BTreeMap::new(),
            length: 0,
        };
        if let Err(error) = writer.write_at(0, data).await {
            let _ = writer.abort().await;
            return Err(error);
        }
        writer.commit().await
    }

    /// Fails with `NotFound` if there is no such blob. Someone who has it open
    /// loses the parts beyond the first chunk.
    pub async fn remove(&self, name: &[u8]) -> Result<()> {
        check_name(name)?;
        self.check(&[Access::Execute, Access::Write]).await?;
        let (chain, id) = self.head(name);
        let mut uncertain = None;
        for _ in 0..ATTEMPTS {
            let Some(blob) = self.find(name).await? else {
                // Gone, whether through this call or another one.
                return match uncertain {
                    Some(_) => Ok(()),
                    None => Err(ThreeFsError::new(
                        StatusCode::NotFound,
                        "no such file in storage",
                    )),
                };
            };
            if let Some(error) = uncertain {
                return Err(error);
            }
            match self.store().remove(chain, id.clone(), blob.version).await {
                Ok(Decision::Applied(_)) => {
                    self.clean(blob.stamp, blob.parts()).await;
                    return Ok(());
                }
                Ok(Decision::Conflict) => {}
                Err(error) => uncertain = Some(error),
            }
        }
        Err(uncertain.unwrap_or_else(busy))
    }

    /// The next names after `after`, at most `limit` of them, with attributes.
    /// A name that exists all the time appears exactly once in the pages,
    /// whatever happens to others.
    pub async fn list(&self, after: &[u8], limit: usize) -> Result<BlobPage> {
        self.check(&[Access::Read]).await?;
        let limit = limit.clamp(1, PAGE);
        let chains = distinct(&self.chains);
        // Names spread evenly, so each chain has its share of the page. A
        // little more makes up for chance.
        let share = (limit / chains.len() + 8).min(limit + 1);
        let prefix = head_prefix(self.id);
        let start = (!after.is_empty()).then(|| ChunkId::new([&prefix[..], after].concat()));
        let mut tasks: Vec<Task<'_, _>> = Vec::new();
        for &chain in &chains {
            let list = self
                .store()
                .list(chain, prefix.clone(), start.clone(), share);
            tasks.push(Box::pin(list));
        }
        let mut names = Vec::new();
        // Up to here, the names of all chains are known.
        let mut known: Option<Bytes> = None;
        for ids in join_all(self.limit(), tasks).await {
            let ids = ids?;
            let full = ids.len() >= share;
            let name = |id: &ChunkId| Bytes::copy_from_slice(&id.as_bytes()[prefix.len()..]);
            if let Some(last) = ids.last().filter(|_| full) {
                let last = name(last);
                known = Some(known.map_or(last.clone(), |known| known.min(last)));
            }
            names.extend(ids.iter().map(name));
        }
        names.sort_unstable();
        if let Some(known) = &known {
            names.truncate(names.partition_point(|name| name <= known));
        }
        let more = known.is_some() || names.len() > limit;
        names.truncate(limit);
        let heads = self.read_heads(&names, HEAD_BYTES).await;
        let mut entries = Vec::with_capacity(names.len());
        let last = names.last().cloned();
        for (name, head) in names.into_iter().zip(heads) {
            if let Some(head) = head? {
                entries.push((name, Blob::decode(&head)?));
            }
        }
        // The caller goes on after the last entry, so it cannot be empty
        // because all names of this page have just been removed.
        if entries.is_empty() && more {
            let last = last.expect("a full chain has names");
            return Box::pin(self.list(&last, limit)).await;
        }
        Ok(BlobPage { entries, more })
    }

    /// Best effort. What stays is found by [`Self::sweep`].
    async fn clean(&self, stamp: Stamp, parts: u32) {
        let chunks = (0..parts).map(|index| self.part(stamp, index)).collect();
        let _ = discard(&**self.store(), self.limit(), chunks).await;
    }

    /// Remove the parts of puts that were interrupted more than two days ago.
    /// Returns their number. Reads every name in the directory if there are any.
    pub async fn sweep(&self) -> Result<u64> {
        self.sweep_after(ORPHAN_GRACE).await
    }

    async fn sweep_after(&self, grace: Duration) -> Result<u64> {
        self.check(&[Access::Execute, Access::ReadWrite]).await?;
        let before = self.stamper.now().saturating_sub(grace.as_micros() as u64);
        let prefix = part_prefix(self.id);
        let mut old = BTreeMap::<Stamp, Vec<_>>::new();
        for chain in distinct(&self.chains) {
            let mut after = None;
            loop {
                let ids = self
                    .store()
                    .list(chain, prefix.clone(), after, PAGE)
                    .await?;
                for id in &ids {
                    let stamp = id.as_bytes().get(prefix.len()..).unwrap_or_default();
                    let stamp = stamp.first_chunk().copied().map(Stamp);
                    let stamp = stamp.ok_or_else(|| corrupt("malformed part of a blob"))?;
                    if stamp.micros() < before {
                        old.entry(stamp).or_default().push((chain, id.clone()));
                    }
                }
                after = ids.last().cloned();
                if ids.len() < PAGE {
                    break;
                }
            }
        }
        let mut last = Bytes::new();
        while !old.is_empty() {
            let page = self.list(&last, PAGE).await?;
            for (_, blob) in &page.entries {
                old.remove(&blob.stamp);
            }
            match page.entries.last() {
                Some((name, _)) if page.more => last = name.clone(),
                _ => break,
            }
        }
        let orphans: Vec<_> = old.into_values().flatten().collect();
        let count = orphans.len() as u64;
        discard(&**self.store(), self.limit(), orphans).await?;
        Ok(count)
    }
}

fn exists() -> ThreeFsError {
    ThreeFsError::new(StatusCode::AlreadyExists, "the file exists in storage")
}

fn busy() -> ThreeFsError {
    ThreeFsError::new(
        StatusCode::TransactionConflict,
        "too many concurrent changes of one file",
    )
}

/// One version of a blob. After it was replaced or removed, reads beyond the
/// first chunk fail with `VersionMismatch`.
pub struct BlobReader<'a, M, S> {
    directory: &'a BlobDirectory<M, S>,
    name: Bytes,
    blob: Blob,
    first: Bytes,
}

impl<M: MetaService + Send, S: FileStore + 'static> BlobReader<'_, M, S> {
    #[must_use]
    pub fn blob(&self) -> &Blob {
        &self.blob
    }

    /// Read up to `len` bytes. A shorter result ends at the end of the blob.
    pub async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        let (blob, directory) = (&self.blob, self.directory);
        let end = blob.length.min(offset.saturating_add(len as u64));
        if offset >= end {
            return Ok(Bytes::new());
        }
        if end <= self.first.len() as u64 {
            return Ok(self.first.slice(offset as usize..end as usize));
        }
        let inline = blob.inline();
        let mut reads = Vec::new();
        let mut at = offset;
        while at < end {
            let ((chain, id), start, size) = if at < inline {
                (directory.head(&self.name), 0, inline)
            } else {
                let index = (at - inline) / u64::from(blob.chunk);
                let part = directory.part(blob.stamp, index as u32);
                let start = inline + index * u64::from(blob.chunk);
                (part, start, blob.chunk.into())
            };
            let until = end.min(start + size);
            let skip = if at < inline { HEAD_BYTES as u64 } else { 0 };
            reads.push(Fetch {
                chain,
                range: ReadRange {
                    id,
                    offset: (at - start + skip) as u32,
                    len: (until - at) as u32,
                },
            });
            at = until;
        }
        let found = fetch(&**directory.store(), directory.limit(), &reads).await;
        let mut data = BytesMut::with_capacity((end - offset) as usize);
        for (index, (read, found)) in reads.iter().zip(found).enumerate() {
            let whole = found?.filter(|found| {
                let same = index > 0 || offset >= inline || found.version == blob.version;
                same && found.data.len() == read.range.len as usize
            });
            let Some(found) = whole else {
                let present = directory.find(&self.name).await?;
                return Err(if present.as_ref() == Some(blob) {
                    corrupt("part of a blob is missing")
                } else {
                    moved_on()
                });
            };
            if reads.len() == 1 {
                return Ok(found.data);
            }
            data.extend_from_slice(&found.data);
        }
        Ok(data.freeze())
    }
}

/// A blob in the making. Writes can come in any order. One that is dropped
/// without [`Self::commit`] or [`Self::abort`] leaves its parts for
/// [`BlobDirectory::sweep`].
pub struct BlobWriter<'a, M, S> {
    directory: &'a BlobDirectory<M, S>,
    name: Bytes,
    mode: PutMode,
    stamp: Stamp,
    started: Started,
    /// Contents of the head.
    first: BytesMut,
    /// The length of each part that exists.
    parts: BTreeMap<u32, u32>,
    length: u64,
}

impl<M: MetaService + Send, S: FileStore + 'static> BlobWriter<'_, M, S> {
    fn inline(&self) -> u64 {
        u64::from(self.directory.chunk) - HEAD_BYTES as u64
    }

    #[must_use]
    pub fn length(&self) -> u64 {
        self.length
    }

    /// After an error, the same bytes have to be written again before a commit.
    pub async fn write_at(&mut self, offset: u64, mut data: Bytes) -> Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        let directory = self.directory;
        let (inline, chunk) = (self.inline(), u64::from(directory.chunk));
        let end = offset.saturating_add(data.len() as u64);
        if end > chunk * u64::from(u32::MAX) {
            return Err(ThreeFsError::new(
                StatusCode::FileTooLarge,
                "a blob cannot be this large",
            ));
        }
        let mut at = offset;
        if at < inline {
            let part = data.split_to((inline - at).min(data.len() as u64) as usize);
            let (from, to) = (at as usize, at as usize + part.len());
            if self.first.len() < to {
                self.first.resize(to, 0);
            }
            self.first[from..to].copy_from_slice(&part);
            at = to as u64;
        }
        let mut tasks: Vec<Task<'_, Result<()>>> = Vec::new();
        let mut written = Vec::new();
        while !data.is_empty() {
            let index = ((at - inline) / chunk) as u32;
            let within = (at - inline) % chunk;
            let part = data.split_to((chunk - within).min(data.len() as u64) as usize);
            at += part.len() as u64;
            written.push((index, within as u32 + part.len() as u32));
            let (chain, id) = directory.part(self.stamp, index);
            let store = directory.store();
            tasks.push(Box::pin(store.write(chain, id, within as u32, part)));
        }
        // Even a failed write may have made the part.
        for (index, end) in written {
            let length = self.parts.entry(index).or_default();
            *length = end.max(*length);
        }
        for result in join_all(directory.limit(), tasks).await {
            result?;
        }
        self.length = self.length.max(end);
        Ok(())
    }

    /// Cut the blob, or extend it with zeros.
    pub async fn set_length(&mut self, length: u64) -> Result<()> {
        let (inline, chunk) = (self.inline(), u64::from(self.directory.chunk));
        if length < self.length {
            self.first
                .truncate(length.min(self.first.len() as u64) as usize);
            for (&index, size) in &mut self.parts {
                let start = inline + u64::from(index) * chunk;
                let keep = length.saturating_sub(start).min((*size).into()) as u32;
                if keep < *size {
                    let (chain, id) = self.directory.part(self.stamp, index);
                    self.directory.store().resize(chain, id, keep).await?;
                    *size = keep;
                }
            }
        } else if length > chunk * u64::from(u32::MAX) {
            return Err(ThreeFsError::new(
                StatusCode::FileTooLarge,
                "a blob cannot be this large",
            ));
        }
        self.length = length;
        Ok(())
    }

    /// Give every part its full length, so that a reader can tell a hole from
    /// a loss. Parts behind the end are not needed.
    async fn fill(&mut self, blob: &Blob) -> Result<()> {
        let (inline, chunk) = (self.inline(), u64::from(self.directory.chunk));
        let mut tasks: Vec<Task<'_, Result<()>>> = Vec::new();
        for index in 0..blob.parts() {
            let start = inline + u64::from(index) * chunk;
            let size = (self.length - start).min(chunk) as u32;
            if self.parts.get(&index) != Some(&size) {
                let (chain, id) = self.directory.part(self.stamp, index);
                tasks.push(Box::pin(self.directory.store().resize(chain, id, size)));
                self.parts.insert(index, size);
            }
        }
        for (&index, _) in self.parts.range(blob.parts()..) {
            let (chain, id) = self.directory.part(self.stamp, index);
            tasks.push(Box::pin(self.directory.store().discard(chain, id)));
        }
        join_all(self.directory.limit(), tasks)
            .await
            .into_iter()
            .collect()
    }

    /// Remove what was written.
    pub async fn abort(self) -> Result<()> {
        let parts = self.parts.keys();
        let chunks = parts.map(|&index| self.directory.part(self.stamp, index));
        let directory = self.directory;
        discard(&**directory.store(), directory.limit(), chunks.collect()).await
    }

    /// Publish the blob. It is durable when this returns. If someone else
    /// replaces or removes the same blob at the same time, this one counts as
    /// the earlier, and can be gone already.
    ///
    /// The outcome is unknown after `Unavailable` or `TimedOut`.
    pub async fn commit(mut self) -> Result<Blob> {
        let mut blob = Blob {
            length: self.length,
            modified: now(),
            stamp: self.stamp,
            chunk: self.directory.chunk,
            version: ChunkVer(0),
        };
        let prepared = self.prepare(&blob).await;
        if let Err(error) = prepared {
            let _ = self.abort().await;
            return Err(error);
        }
        let inline = self.length.min(self.inline()) as usize;
        self.first.resize(inline, 0);
        let value = blob.encode(&self.first);
        let (chain, id) = self.directory.head(&self.name);
        for _ in 0..ATTEMPTS {
            // The first attempt of a creation needs no look.
            let old = match self.mode {
                PutMode::Create => None,
                PutMode::Replace => self.directory.find(&self.name).await?,
            };
            let expect = old
                .as_ref()
                .map_or(Expect::Absent, |old| Expect::Version(old.version));
            let put = self
                .directory
                .store()
                .put(chain, id.clone(), value.clone(), expect)
                .await;
            match put {
                Ok(Decision::Applied(version)) => {
                    if let Some(old) = old {
                        self.directory.clean(old.stamp, old.parts()).await;
                    }
                    blob.version = version;
                    return Ok(blob);
                }
                // An earlier attempt inside the store may have been this one.
                Ok(Decision::Conflict) if self.published().await? => {
                    if let Some(old) = old {
                        self.directory.clean(old.stamp, old.parts()).await;
                    }
                    return Ok(blob);
                }
                Ok(Decision::Conflict) if self.mode == PutMode::Create => {
                    let _ = self.abort().await;
                    return Err(exists());
                }
                // Someone changed the old version after this commit began.
                // That is the same as if they had changed the new one.
                Ok(Decision::Conflict) if old.is_some() => {
                    let _ = self.abort().await;
                    return Ok(blob);
                }
                Ok(Decision::Conflict) => {}
                Err(error) => {
                    return match self.directory.find(&self.name).await {
                        Ok(Some(found)) if found.stamp == self.stamp => {
                            if let Some(old) = old {
                                self.directory.clean(old.stamp, old.parts()).await;
                            }
                            Ok(found)
                        }
                        // It may still arrive, so its parts have to stay.
                        _ => Err(error),
                    };
                }
            }
        }
        let _ = self.abort().await;
        Err(busy())
    }

    async fn published(&self) -> Result<bool> {
        let found = self.directory.find(&self.name).await?;
        Ok(found.is_some_and(|found| found.stamp == self.stamp))
    }

    async fn prepare(&mut self, blob: &Blob) -> Result<()> {
        self.fill(blob).await?;
        if self.directory.stamper.is_late(self.started, ORPHAN_GRACE) {
            return Err(ThreeFsError::new(
                StatusCode::TimedOut,
                "writing the blob took too long",
            ));
        }
        self.directory
            .check(&[Access::Execute, Access::Write])
            .await
    }
}

#[cfg(test)]
mod tests {
    use threefs_core::{ChainTableId, ChainTableVersion, Gid, Uid};
    use threefs_meta::{FixedChains, MetaStore, PartitionedKv, StoreOptions, SystemClock};
    use threefs_proto::services::{Layout, RemoveKind};

    use super::super::{FsConfig, StoredFiles};
    use super::*;
    use crate::MemoryStore;

    #[tokio::test]
    async fn a_sweep_removes_only_what_no_head_names() {
        let store = Arc::new(MemoryStore::default());
        let tables = ChainTables::default();
        let (table, version) = (ChainTableId(1), ChainTableVersion(1));
        tables.insert(table, version, (1..=3).map(ChainId).collect());
        let meta = MetaStore::open(
            PartitionedKv::in_memory(1).unwrap(),
            StoredFiles::new(store.clone(), tables.clone(), 4),
            FixedChains {
                table,
                version,
                chains: 3,
            },
            SystemClock,
            Layout::template(table, 1000, 3),
            StoreOptions::default(),
        )
        .await
        .unwrap();
        let fs = FsClient::new(meta, store.clone(), tables, FsConfig::default());
        let user = UserInfo {
            uid: Uid(0),
            gid: Gid(0),
            groups: vec![],
        };
        let path = || PathAt::root("b");
        fs.make_blob_directory(&user, path(), 0o700, None)
            .await
            .unwrap();
        let directory = fs.blob_directory(&user, path()).await.unwrap();
        let data = Bytes::from(vec![3; 5000]);
        let whole = directory.put(b"whole", data.clone(), PutMode::Create);
        whole.await.unwrap();
        let live = store.len();
        let mut writer = directory.begin(b"lost", PutMode::Create).await.unwrap();
        writer.write_at(0, data.clone()).await.unwrap();
        drop(writer);
        assert_eq!(store.len(), live + 5);
        tokio::time::sleep(Duration::from_millis(2)).await;
        assert_eq!(directory.sweep().await.unwrap(), 0);
        assert_eq!(directory.sweep_after(Duration::ZERO).await.unwrap(), 5);
        assert_eq!(store.len(), live);
        let reader = directory.open(b"whole").await.unwrap();
        assert_eq!(reader.read_at(0, 9999).await.unwrap(), data);

        // Someone removes the directory. This client notices in time.
        directory.remove(b"whole").await.unwrap();
        fs.remove(&user, path(), RemoveKind::Any).await.unwrap();
        let long_ago = Instant::now().checked_sub(CONFIRM * 2).unwrap();
        directory.seen.lock().unwrap().at = long_ago;
        let late = directory.put(b"late", data, PutMode::Create).await;
        assert_eq!(late.unwrap_err().code(), StatusCode::NotFound);
        assert_eq!(store.len(), 0);
    }
}
