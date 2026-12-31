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
    /// Whether both have the same content for the same reason. Their times can
    /// differ.
    #[must_use]
    pub fn same_data(&self, other: &Self) -> bool {
        self.stamp == other.stamp
    }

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
/// Clones share what they know about it.
pub struct BlobDirectory<M, S> {
    shared: Arc<Shared<M, S>>,
    user: UserInfo,
}

impl<M, S> Clone for BlobDirectory<M, S> {
    fn clone(&self) -> Self {
        self.for_user(&self.user)
    }
}

impl<M, S> BlobDirectory<M, S> {
    /// The same directory with the rights of someone else.
    #[must_use]
    pub fn for_user(&self, user: &UserInfo) -> Self {
        Self {
            shared: self.shared.clone(),
            user: user.clone(),
        }
    }
}

struct Shared<M, S> {
    fs: FsClient<M, S>,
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
            shared: Arc::new(Shared {
                id: inode.id,
                chunk: layout.chunk_size,
                chains: stripe(layout, &self.0.tables).await?,
                stamper: Stamper::new(self.0.client, system_clock()),
                seen: Mutex::new(Seen {
                    inode,
                    at: Instant::now(),
                }),
                fs: self.clone(),
            }),
        })
    }
}

impl<M: MetaService + Send, S: FileStore + 'static> BlobDirectory<M, S> {
    fn store(&self) -> &Arc<S> {
        &self.shared.fs.0.store
    }

    fn limit(&self) -> usize {
        self.shared.fs.0.config.concurrency
    }

    /// The directory as seen at most half a minute ago, or a moment ago after
    /// [`Self::notice`].
    #[must_use]
    pub fn inode(&self) -> Inode {
        self.shared
            .seen
            .lock()
            .expect("directory lock")
            .inode
            .clone()
    }

    /// A number for `stat`. It depends on the directory and the name alone, and
    /// is never that of an inode in the metadata service. Two names share one
    /// with a probability of 1 in 2^63.
    #[must_use]
    pub fn inode_number(&self, name: &[u8]) -> u64 {
        blob_number(self.shared.id.get(), name)
    }

    /// Like [`Self::inode_number`], and different for each version of the data.
    #[must_use]
    pub fn version_number(&self, name: &[u8], blob: &Blob) -> u64 {
        self.number_of(name, blob.stamp)
    }

    fn number_of(&self, name: &[u8], stamp: Stamp) -> u64 {
        blob_number(self.shared.id.get(), &[&stamp.0, name].concat())
    }

    /// Use a newer state of the directory than the last one.
    pub fn notice(&self, inode: Inode) {
        let at = Instant::now();
        *self.shared.seen.lock().expect("directory lock") = Seen { inode, at };
    }

    /// Look at the directory again if the last time is too long ago.
    async fn check(&self, access: &[Access]) -> Result<()> {
        let old = self
            .shared
            .seen
            .lock()
            .expect("directory lock")
            .at
            .elapsed()
            > CONFIRM;
        if old {
            let at = Instant::now();
            let found = self
                .shared
                .fs
                .stat_inodes(vec![self.shared.id])
                .await?
                .pop()
                .flatten();
            let inode = found.filter(|inode| inode.links > 0);
            let inode = inode.ok_or_else(|| {
                ThreeFsError::new(StatusCode::NotFound, "the directory was removed")
            })?;
            *self.shared.seen.lock().expect("directory lock") = Seen { inode, at };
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
        let slot = blob_slot(self.shared.id.get(), name, self.shared.chains.len());
        let id = [&head_prefix(self.shared.id)[..], name].concat();
        (self.shared.chains[slot], ChunkId::new(id))
    }

    fn part(&self, stamp: Stamp, index: u32) -> (ChainId, ChunkId) {
        let slot = part_slot(&stamp.0, index, self.shared.chains.len());
        let id = [
            &part_prefix(self.shared.id)[..],
            &stamp.0,
            &index.to_be_bytes(),
        ]
        .concat();
        (self.shared.chains[slot], ChunkId::new(id))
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

    /// Like [`Self::stat`] for someone who found the blob before.
    pub async fn look(&self, name: &[u8]) -> Result<Option<Blob>> {
        self.check(&[]).await?;
        self.find(name).await
    }

    /// `None` if there is no such blob.
    pub async fn stat(&self, name: &[u8]) -> Result<Option<Blob>> {
        check_name(name)?;
        self.check(&[Access::Execute]).await?;
        self.find(name).await
    }

    /// Open the present version for reading.
    pub async fn open(&self, name: &[u8]) -> Result<BlobReader<M, S>> {
        check_name(name)?;
        self.check(&[Access::Execute, Access::Read]).await?;
        let name = Bytes::copy_from_slice(name);
        let len = FIRST_READ.min(self.shared.chunk as usize);
        let found = self.read_heads(std::slice::from_ref(&name), len).await;
        let found = found.into_iter().next().expect("one read")?;
        let found = found
            .ok_or_else(|| ThreeFsError::new(StatusCode::NotFound, "no such file in storage"))?;
        Ok(BlobReader {
            blob: Blob::decode(&found)?,
            first: found.data.slice(HEAD_BYTES..),
            directory: self.clone(),
            name,
        })
    }

    /// Start a new blob or a new version. Nobody sees it before the commit.
    pub async fn begin(&self, name: &[u8], mode: PutMode) -> Result<BlobWriter<M, S>> {
        check_name(name)?;
        self.check(&[Access::Execute, Access::Write]).await?;
        if mode == PutMode::Create && self.find(name).await?.is_some() {
            return Err(exists());
        }
        Ok(self.writer(name, mode))
    }

    fn writer(&self, name: &[u8], mode: PutMode) -> BlobWriter<M, S> {
        BlobWriter {
            directory: self.clone(),
            name: Bytes::copy_from_slice(name),
            mode,
            base: None,
            stamp: self.shared.stamper.next(),
            started: self.shared.stamper.start(),
            first: BytesMut::new(),
            parts: BTreeMap::new(),
            tail: None,
            length: 0,
            modified: None,
            failed: false,
        }
    }

    /// Start a new version with the first `limit` bytes of the one that
    /// `reader` has open. They are copied. The commit fails with
    /// `VersionMismatch` if someone else replaces that version first. If
    /// someone removes it, the commit succeeds and the new version is gone
    /// too, like a file that is removed while it is open.
    pub async fn revise(&self, reader: &BlobReader<M, S>, limit: u64) -> Result<BlobWriter<M, S>> {
        self.check(&[Access::Execute, Access::Write]).await?;
        let mut writer = self.writer(&reader.name, PutMode::Replace);
        writer.base = Some(reader.blob.clone());
        let end = limit.min(reader.blob.length);
        // Whole parts, except in front of the first one.
        let step = u64::from(self.shared.chunk) * self.limit() as u64;
        let mut copied = async || {
            while writer.length < end {
                let len = step - (writer.length + HEAD_BYTES as u64) % step;
                let len = len.min(end - writer.length) as usize;
                let data = reader.read_at(writer.length, len).await?;
                writer.write_at(writer.length, data).await?;
            }
            Ok(())
        };
        if let Err(error) = copied().await {
            let _ = writer.abort().await;
            return Err(error);
        }
        Ok(writer)
    }

    /// A reader for a version that this client has just written.
    #[must_use]
    pub fn reader(&self, name: &[u8], blob: Blob) -> BlobReader<M, S> {
        BlobReader {
            directory: self.clone(),
            name: Bytes::copy_from_slice(name),
            blob,
            first: Bytes::new(),
        }
    }

    /// Change the time of the present version without writing its data again.
    pub async fn set_modified(&self, name: &[u8], modified: i64) -> Result<Blob> {
        check_name(name)?;
        self.check(&[Access::Execute, Access::Write]).await?;
        let (chain, id) = self.head(name);
        let names = [Bytes::copy_from_slice(name)];
        for _ in 0..ATTEMPTS {
            let found = self.read_heads(&names, self.shared.chunk as usize).await;
            let found = found.into_iter().next().expect("one read")?;
            let found = found.ok_or_else(|| {
                ThreeFsError::new(StatusCode::NotFound, "no such file in storage")
            })?;
            let mut blob = Blob::decode(&found)?;
            blob.modified = modified;
            let value = blob.encode(&found.data[HEAD_BYTES..]);
            let expect = Expect::Version(blob.version);
            let put = self.store().put(chain, id.clone(), value, expect).await?;
            match put {
                Decision::Applied(version) => {
                    blob.version = version;
                    return Ok(blob);
                }
                // An earlier attempt inside the store may have been this one.
                Decision::Conflict => {
                    if let Some(present) = self.find(name).await?
                        && present.stamp == blob.stamp
                        && present.modified == modified
                    {
                        return Ok(present);
                    }
                }
            }
        }
        Err(busy())
    }

    /// Store a whole blob.
    pub async fn put(&self, name: &[u8], data: Bytes, mode: PutMode) -> Result<Blob> {
        check_name(name)?;
        self.check(&[Access::Execute, Access::Write]).await?;
        let mut writer = self.writer(name, mode);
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
        let chains = distinct(&self.shared.chains);
        // Names spread evenly, so each chain has its share of the page. A
        // little more makes up for chance.
        let share = (limit / chains.len() + 8).min(limit + 1);
        let prefix = head_prefix(self.shared.id);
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
        let before = self
            .shared
            .stamper
            .now()
            .saturating_sub(grace.as_micros() as u64);
        let prefix = part_prefix(self.shared.id);
        let mut old = BTreeMap::<Stamp, Vec<_>>::new();
        for chain in distinct(&self.shared.chains) {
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
pub struct BlobReader<M, S> {
    directory: BlobDirectory<M, S>,
    name: Bytes,
    blob: Blob,
    first: Bytes,
}

impl<M: MetaService + Send, S: FileStore + 'static> BlobReader<M, S> {
    #[must_use]
    pub fn blob(&self) -> &Blob {
        &self.blob
    }

    /// Read up to `len` bytes. A shorter result ends at the end of the blob.
    pub async fn read_at(&self, offset: u64, len: usize) -> Result<Bytes> {
        let (blob, directory) = (&self.blob, &self.directory);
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
            let whole = found?.ok_or(None).and_then(|found| {
                let same = index > 0 || offset >= inline || found.version == blob.version;
                if same && found.data.len() == read.range.len as usize {
                    Ok(found)
                } else {
                    Err(Some(found))
                }
            });
            let found = match whole {
                Ok(found) => found,
                Err(found) => {
                    let present = directory.find(&self.name).await?;
                    let present = present.filter(|present| present.stamp == blob.stamp);
                    let present = present.ok_or_else(moved_on)?;
                    // A new time gives the head another version with the same data.
                    found
                        .filter(|found| {
                            index == 0
                                && offset < inline
                                && found.version == present.version
                                && found.data.len() == read.range.len as usize
                        })
                        .ok_or_else(|| {
                            if present.version == blob.version {
                                corrupt("part of a blob is missing")
                            } else {
                                moved_on()
                            }
                        })?
                }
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
pub struct BlobWriter<M, S> {
    directory: BlobDirectory<M, S>,
    name: Bytes,
    mode: PutMode,
    /// The version whose data this one continues.
    base: Option<Blob>,
    stamp: Stamp,
    started: Started,
    /// Contents of the head.
    first: BytesMut,
    /// The length of each part that exists.
    parts: BTreeMap<u32, u32>,
    /// The end of the last write, until its part is full.
    tail: Option<Tail>,
    length: u64,
    modified: Option<i64>,
    failed: bool,
}

/// Bytes of one part that storage does not have yet.
struct Tail {
    index: u32,
    start: u32,
    data: BytesMut,
}

impl Tail {
    fn end(&self) -> u32 {
        self.start + self.data.len() as u32
    }
}

impl<M: MetaService + Send, S: FileStore + 'static> BlobWriter<M, S> {
    fn inline(&self) -> u64 {
        u64::from(self.directory.shared.chunk) - HEAD_BYTES as u64
    }

    #[must_use]
    pub fn length(&self) -> u64 {
        self.length
    }

    /// See [`BlobDirectory::version_number`].
    #[must_use]
    pub fn version_number(&self) -> u64 {
        self.directory.number_of(&self.name, self.stamp)
    }

    /// The time that the blob will show, in place of that of the commit. A
    /// later write or change of the length withdraws it.
    pub fn set_modified(&mut self, modified: i64) {
        self.modified = Some(modified);
    }

    /// The time that the blob would show if it were published now.
    #[must_use]
    pub fn modified(&self) -> i64 {
        self.modified.unwrap_or_else(now)
    }

    /// Consecutive small writes are collected until they fill a chunk, so an
    /// error can also be that of an earlier write. After one, a commit fails.
    pub async fn write_at(&mut self, offset: u64, data: Bytes) -> Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        let limit = u64::from(self.directory.shared.chunk) * u64::from(u32::MAX);
        let end = offset.saturating_add(data.len() as u64);
        if end > limit {
            return Err(ThreeFsError::new(
                StatusCode::FileTooLarge,
                "a blob cannot be this large",
            ));
        }
        self.modified = None;
        self.store(offset, data).await?;
        self.length = self.length.max(end);
        Ok(())
    }

    async fn store(&mut self, offset: u64, mut data: Bytes) -> Result<()> {
        let (inline, chunk) = (self.inline(), self.directory.shared.chunk);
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
        let mut whole = Vec::new();
        while !data.is_empty() {
            let index = ((at - inline) / u64::from(chunk)) as u32;
            let start = ((at - inline) % u64::from(chunk)) as u32;
            let part = data.split_to(((chunk - start) as usize).min(data.len()));
            at += part.len() as u64;
            match &mut self.tail {
                Some(tail) if tail.index == index && tail.end() == start => {
                    tail.data.extend_from_slice(&part);
                }
                _ if part.len() == chunk as usize => {
                    // It replaces all that was there.
                    self.tail.take_if(|tail| tail.index == index);
                    whole.push((index, 0, part));
                    continue;
                }
                _ => {
                    // What it overlaps has to be there first.
                    self.flush().await?;
                    let mut data = BytesMut::with_capacity((chunk - start) as usize);
                    data.extend_from_slice(&part);
                    self.tail = Some(Tail { index, start, data });
                }
            }
            if let Some(tail) = self.tail.take_if(|tail| tail.end() == chunk) {
                whole.push((tail.index, tail.start, tail.data.freeze()));
            }
        }
        self.send(whole).await
    }

    async fn flush(&mut self) -> Result<()> {
        let tail = self.tail.take();
        let tail = tail.map(|tail| (tail.index, tail.start, tail.data.freeze()));
        self.send(tail.into_iter().collect()).await
    }

    async fn send(&mut self, data: Vec<(u32, u32, Bytes)>) -> Result<()> {
        // Even a failed write may have made the part.
        for (index, start, data) in &data {
            let length = self.parts.entry(*index).or_default();
            *length = (*length).max(start + data.len() as u32);
        }
        let directory = &self.directory;
        let (inline, chunk) = (self.inline(), directory.shared.chunk);
        let stripe_from = directory.shared.fs.0.config.stripe_from;
        let tasks = data.into_iter().map(|(index, start, data)| {
            let (chain, id) = directory.part(self.stamp, index);
            let at = inline + u64::from(index) * u64::from(chunk);
            let large = stripe_from.is_some_and(|from| at >= from);
            Box::pin(async move {
                if large && data.len() == chunk as usize {
                    directory.store().write_full(chain, id, data).await
                } else {
                    directory.store().write(chain, id, start, data).await
                }
            }) as Task<'_, Result<()>>
        });
        let results = join_all(directory.limit(), tasks.collect()).await;
        let result = results.into_iter().collect();
        self.failed |= Result::is_err(&result);
        result
    }

    /// What was written so far. A shorter result ends at the end of the blob.
    pub async fn read_at(&mut self, offset: u64, len: usize) -> Result<Bytes> {
        self.flush().await?;
        let (inline, chunk) = (self.inline(), u64::from(self.directory.shared.chunk));
        let end = self.length.min(offset.saturating_add(len as u64));
        let mut out = BytesMut::zeroed(end.saturating_sub(offset) as usize);
        if offset < inline.min(end) {
            let to = end.min(self.first.len() as u64) as usize;
            let data = self.first.get(offset as usize..to).unwrap_or_default();
            out[..data.len()].copy_from_slice(data);
        }
        let (mut reads, mut places) = (Vec::new(), Vec::new());
        let mut at = offset.max(inline);
        while at < end {
            let index = ((at - inline) / chunk) as u32;
            let start = (at - inline) % chunk;
            let len = (chunk - start).min(end - at);
            if self.parts.contains_key(&index) {
                let (chain, id) = self.directory.part(self.stamp, index);
                let range = ReadRange {
                    id,
                    offset: start as u32,
                    len: len as u32,
                };
                reads.push(Fetch { chain, range });
                places.push((at - offset) as usize);
            }
            at += len;
        }
        let directory = &self.directory;
        let found = fetch(&**directory.store(), directory.limit(), &reads).await;
        for (place, found) in places.into_iter().zip(found) {
            // A gap at the end of a part has no bytes there yet.
            let data = found?.map(|found| found.data).unwrap_or_default();
            out[place..place + data.len()].copy_from_slice(&data);
        }
        Ok(out.freeze())
    }

    /// Cut the blob, or extend it with zeros.
    pub async fn set_length(&mut self, length: u64) -> Result<()> {
        let (inline, chunk) = (self.inline(), u64::from(self.directory.shared.chunk));
        self.flush().await?;
        self.modified = None;
        if length < self.length {
            self.first
                .truncate(length.min(self.first.len() as u64) as usize);
            for (&index, size) in &mut self.parts {
                let start = inline + u64::from(index) * chunk;
                let keep = length.saturating_sub(start).min((*size).into()) as u32;
                if keep < *size {
                    let (chain, id) = self.directory.part(self.stamp, index);
                    let resized = self.directory.store().resize(chain, id, keep).await;
                    self.failed |= resized.is_err();
                    resized?;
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
        let (inline, chunk) = (self.inline(), u64::from(self.directory.shared.chunk));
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
        let directory = &self.directory;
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
            modified: self.modified(),
            stamp: self.stamp,
            chunk: self.directory.shared.chunk,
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
            if let Some(base) = &self.base
                && old.as_ref().is_none_or(|old| old.stamp != base.stamp)
                && !self.published().await?
            {
                let _ = self.abort().await;
                return if old.is_some() {
                    Err(moved_on())
                } else {
                    Ok(blob)
                };
            }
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
                Ok(Decision::Conflict) => {
                    let Some(old) = old.filter(|_| self.base.is_none()) else {
                        continue;
                    };
                    // Only its time can change without a replacement.
                    let present = self.directory.find(&self.name).await?;
                    if present.is_none_or(|present| present.stamp != old.stamp) {
                        let _ = self.abort().await;
                        return Ok(blob);
                    }
                }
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
        self.flush().await?;
        if self.failed {
            return Err(ThreeFsError::new(
                StatusCode::Unavailable,
                "an earlier write of this blob failed",
            ));
        }
        self.fill(blob).await?;
        if self
            .directory
            .shared
            .stamper
            .is_late(self.started, ORPHAN_GRACE)
        {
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
        assert_eq!(store.len(), live + 4);
        tokio::time::sleep(Duration::from_millis(2)).await;
        assert_eq!(directory.sweep().await.unwrap(), 0);
        assert_eq!(directory.sweep_after(Duration::ZERO).await.unwrap(), 4);
        assert_eq!(store.len(), live);
        let reader = directory.open(b"whole").await.unwrap();
        assert_eq!(reader.read_at(0, 9999).await.unwrap(), data);

        // Someone removes the directory. This client notices in time.
        directory.remove(b"whole").await.unwrap();
        fs.remove(&user, path(), RemoveKind::Any).await.unwrap();
        let long_ago = Instant::now().checked_sub(CONFIRM * 2).unwrap();
        directory.shared.seen.lock().unwrap().at = long_ago;
        let late = directory.put(b"late", data, PutMode::Create).await;
        assert_eq!(late.unwrap_err().code(), StatusCode::NotFound);
        assert_eq!(store.len(), 0);
    }
}
