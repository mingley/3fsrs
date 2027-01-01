//! Chunk-direct cache for inference: no metadata service on any path.
//!
//! Blobs form trees, such as the token prefixes of one conversation. A
//! `(root, depth)` pair and the key select a chain. See [`layout`] for the
//! persisted format and [`crate::Placement`] for the mapping.
//!
//! Storage servers remember when a blob was last read. `threefs-gc` asks them.
//! Not provided: writing new blobs directly as stripes.

mod layout;

pub use layout::{BlobKey, BlobMeta, MAX_BLOB, MAX_BLOB_KEY};

use std::collections::{BTreeSet, HashMap};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use threefs_core::{
    ChainId, ChunkId, ChunkVer, ClientId, Result, StatusCode, ThreeFsError, crc32c, crc32c_extend,
};
use threefs_storage::{MAX_VALUE, ReadRange};

use crate::codec::{Attrs, corrupt, invalid};
use crate::placement::Placement;
use crate::stamp::{Stamp, Stamper, WallClock, system_clock};
use crate::store::{ChunkStore, Decision, Expect, Fetch, Task, Versioned, fetch, join_all};
use layout::{
    HEAD_BYTES, KINDS, Table, decode_head, encode_head, end_of_table, inline_len, table_of,
};

/// Attempts to settle one key against concurrent writers.
const ATTEMPTS: usize = 8;

#[derive(Clone)]
pub struct KvCacheConfig {
    /// 1-16 bytes, without ':'. Isolates the keys of one table.
    pub table: String,
    pub placement: Placement,
    /// Storage calls in flight for one client call.
    pub concurrency: usize,
    /// Age at which an unreferenced part counts as abandoned. A large write
    /// that takes longer than half of this fails instead of publishing. Must
    /// exceed the worst clock skew and storage timeout combined.
    pub orphan_grace: Duration,
    pub clock: WallClock,
}

impl KvCacheConfig {
    pub fn new(table: impl Into<String>, placement: Placement) -> Self {
        Self {
            table: table.into(),
            placement,
            concurrency: 64,
            orphan_grace: Duration::from_secs(600),
            clock: system_clock(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct WriteBlob {
    pub key: BlobKey,
    pub data: Bytes,
    /// Key of the blob one level up in the same tree.
    pub parent: Option<Bytes>,
    pub attrs: Attrs,
    /// Replace an existing blob. Cached blobs are normally named by content,
    /// so the default keeps the present one and skips the work.
    pub overwrite: bool,
}

impl WriteBlob {
    pub fn new(key: BlobKey, data: impl Into<Bytes>) -> Self {
        Self {
            key,
            data: data.into(),
            parent: None,
            attrs: Attrs::new(),
            overwrite: false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Written {
    /// This write is now visible, under the given stamp.
    Stored(Stamp),
    /// `overwrite` was false and another blob was already present.
    Present,
}

#[derive(Debug, Clone)]
pub struct ReadBlob {
    pub key: BlobKey,
    /// Expected data length. Too small costs a second round trip, too large
    /// makes fewer reads share one call. Neither affects the result.
    pub len_hint: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Blob {
    pub meta: BlobMeta,
    pub data: Bytes,
}

/// One listed blob. The chain and version address exactly this instance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Listed {
    pub key: BlobKey,
    pub meta: BlobMeta,
    pub chain: ChainId,
    chunk: ChunkId,
    version: ChunkVer,
}

impl Listed {
    /// The chunk that every read of this blob reads first.
    #[must_use]
    pub fn head(&self) -> &ChunkId {
        &self.chunk
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Page<T> {
    pub items: Vec<T>,
    /// Chunks that could not be read. They are missing from `items`.
    pub failures: Vec<(ChunkId, ThreeFsError)>,
    /// Pass back to continue. `None` once the chain is exhausted.
    pub next: Option<ChunkId>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Collected {
    pub scanned: usize,
    pub removed: usize,
    /// Parts that could not be examined or removed. They stay in place.
    pub failures: Vec<(ChunkId, ThreeFsError)>,
    pub next: Option<ChunkId>,
}

/// What [`KvCacheClient::clear`] did with one page.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Cleared {
    pub removed: usize,
    /// Data of the removed blobs.
    pub bytes: u64,
    /// Blobs that were replaced or removed meanwhile. They stay as they are.
    pub changed: usize,
    /// Blobs that could not be read or removed. They may still be in place.
    pub failures: Vec<(ChunkId, ThreeFsError)>,
    pub next: Option<ChunkId>,
}

/// Names of all tables with anything on this chain, in byte order. A table
/// exists as long as it has a blob, or a part that waits for
/// [`KvCacheClient::collect`]. This takes two short listings for each name,
/// however much the tables hold. Not a snapshot.
pub async fn tables<S: ChunkStore>(store: &S, chain: ChainId) -> Result<BTreeSet<String>> {
    let mut names = BTreeSet::new();
    for kind in KINDS {
        let mut after = None;
        while let Some(id) = store.list(chain, vec![kind], after, 1).await?.pop() {
            let name = table_of(&id)?;
            after = Some(end_of_table(kind, name));
            names.insert(name.to_owned());
        }
    }
    Ok(names)
}

/// A head and its chain, or a miss.
type Found = Result<Option<(ChainId, Head)>>;

struct Head {
    version: ChunkVer,
    meta: BlobMeta,
    /// Offset of the data within the chunk.
    start: usize,
    /// Whatever the read returned, from the start of the chunk.
    bytes: Bytes,
}

pub struct KvCacheClient<S> {
    store: S,
    table: Table,
    config: KvCacheConfig,
    stamps: Stamper,
}

fn contended() -> ThreeFsError {
    ThreeFsError::new(StatusCode::Unavailable, "blob is changing too quickly")
}

impl<S: ChunkStore> KvCacheClient<S> {
    /// `client` must be unique among concurrently running clients.
    pub fn new(store: S, client: ClientId, config: KvCacheConfig) -> Result<Self> {
        if config.concurrency == 0 || config.orphan_grace.is_zero() {
            return Err(invalid("expected nonzero concurrency and grace period"));
        }
        Ok(Self {
            store,
            table: Table::new(&config.table)?,
            stamps: Stamper::new(client, config.clock.clone()),
            config,
        })
    }

    pub fn store(&self) -> &S {
        &self.store
    }

    /// Chains of every distinct tree in a batch, computed once each.
    fn trees<'a>(
        &self,
        keys: impl Iterator<Item = &'a BlobKey>,
    ) -> HashMap<&'a Bytes, Vec<ChainId>> {
        let mut trees = HashMap::new();
        for key in keys {
            trees
                .entry(&key.root)
                .or_insert_with(|| self.config.placement.tree(self.table.name(), &key.root));
        }
        trees
    }

    fn head_chain(&self, tree: &[ChainId], key: &BlobKey) -> ChainId {
        tree[self.config.placement.slot(&key.key, key.depth)]
    }

    fn range(&self, chain: ChainId, key: &[u8], len: usize) -> Fetch {
        Fetch {
            chain,
            range: ReadRange {
                id: self.table.head(key),
                offset: 0,
                len: len.min(MAX_VALUE) as u32,
            },
        }
    }

    fn parse(answer: Option<Versioned>) -> Result<Option<std::result::Result<Head, ()>>> {
        let Some(Versioned { version, data }) = answer else {
            return Ok(None);
        };
        Ok(Some(match decode_head(&data)? {
            Some((meta, start)) => Ok(Head {
                version,
                meta,
                start,
                bytes: data,
            }),
            None => Err(()),
        }))
    }

    /// Read a head and at least its metadata.
    async fn head(&self, chain: ChainId, key: &[u8], len: usize) -> Result<Option<Head>> {
        let read = [self.range(chain, key, len.max(HEAD_BYTES))];
        let answer = fetch(&self.store, 1, &read).await.remove(0)?;
        match Self::parse(answer)? {
            None => Ok(None),
            Some(Ok(head)) => Ok(Some(head)),
            Some(Err(())) => Err(corrupt("truncated KVCache head")),
        }
    }

    /// Results follow the input order. `None` is a miss.
    pub async fn read(&self, reads: &[ReadBlob]) -> Vec<Result<Option<Blob>>> {
        // Typical metadata is far below its maximum. Guess, then recover.
        const RECORD_HINT: usize = 512;
        let heads = self
            .heads(reads.iter().map(|read| {
                let len = read.len_hint.saturating_add(RECORD_HINT);
                (&read.key, len)
            }))
            .await;
        let mut tasks: Vec<Task<'_, _>> = Vec::with_capacity(reads.len());
        for (read, head) in reads.iter().zip(heads) {
            tasks.push(Box::pin(async move {
                match head? {
                    Some((chain, head)) => self.complete(chain, &read.key, head).await,
                    None => Ok(None),
                }
            }));
        }
        join_all(self.config.concurrency, tasks).await
    }

    /// Metadata only. For presence checks before scheduling a load.
    pub async fn stat(&self, keys: &[BlobKey]) -> Vec<Result<Option<BlobMeta>>> {
        self.heads(keys.iter().map(|key| (key, 1024)))
            .await
            .into_iter()
            .map(|head| Ok(head?.map(|(_, head)| head.meta)))
            .collect()
    }

    /// [`Self::stat`] in the form of a listing, to ask storage about the blobs
    /// or to remove exactly these.
    pub async fn find(&self, keys: &[BlobKey]) -> Vec<Result<Option<Listed>>> {
        let heads = self.heads(keys.iter().map(|key| (key, 1024))).await;
        let found = keys.iter().zip(heads).map(|(key, head)| {
            Ok(head?.map(|(chain, head)| Listed {
                key: key.clone(),
                meta: head.meta,
                chain,
                chunk: self.table.head(&key.key),
                version: head.version,
            }))
        });
        found.collect()
    }

    /// Number of leading keys that are present, for longest-prefix matching.
    /// A key that cannot be checked ends the prefix, so the answer is safe to
    /// act on but may be shorter than the truth.
    pub async fn match_prefix(&self, keys: &[BlobKey]) -> usize {
        self.stat(keys)
            .await
            .iter()
            .take_while(|answer| matches!(answer, Ok(Some(_))))
            .count()
    }

    /// Fetch heads in shared batches, with at least their whole metadata.
    fn heads<'a>(
        &'a self,
        keys: impl Iterator<Item = (&'a BlobKey, usize)>,
    ) -> Task<'a, Vec<Found>> {
        let keys: Vec<_> = keys.collect();
        let trees = self.trees(keys.iter().map(|(key, _)| *key));
        let mut slots = Vec::with_capacity(keys.len());
        let mut reads = Vec::with_capacity(keys.len());
        for (key, len) in keys {
            let slot = key.validate().map(|()| {
                let chain = self.head_chain(&trees[&key.root], key);
                reads.push(self.range(chain, &key.key, len));
                chain
            });
            slots.push((key, slot));
        }
        Box::pin(async move {
            let answers = fetch(&self.store, self.config.concurrency, &reads).await;
            let mut answers = answers.into_iter();
            let mut tasks: Vec<Task<'_, _>> = Vec::with_capacity(slots.len());
            for (key, slot) in slots {
                let slot = slot.map(|chain| (chain, answers.next().expect("one answer per read")));
                tasks.push(Box::pin(async move {
                    let (chain, answer) = slot?;
                    let head = match Self::parse(answer?)? {
                        None => return Ok(None),
                        Some(Ok(head)) => head,
                        Some(Err(())) => match self.head(chain, &key.key, HEAD_BYTES).await? {
                            None => return Ok(None),
                            Some(head) => head,
                        },
                    };
                    if head.meta.root != key.root || head.meta.depth != key.depth {
                        return Err(invalid("blob exists under another root or depth"));
                    }
                    Ok(Some((chain, head)))
                }));
            }
            join_all(self.config.concurrency, tasks).await
        })
    }

    async fn complete(
        &self,
        chain: ChainId,
        key: &BlobKey,
        mut head: Head,
    ) -> Result<Option<Blob>> {
        for _ in 0..ATTEMPTS {
            let total = head.meta.len as usize;
            let end = head.start + inline_len(head.start, total);
            if head.bytes.len() < end {
                // The hint was too small. Another version may answer this
                // time, which is fine because it answers for the whole head.
                match self.head(chain, &key.key, end).await? {
                    Some(next) => head = next,
                    None => return Ok(None),
                }
                continue;
            }
            let first = head.bytes.slice(head.start..end);
            let Some(data) = self.assemble(chain, key, &head.meta, first).await? else {
                // An overwrite or removal reclaims parts after moving the
                // head. The same head without its parts is data loss.
                let old = head.meta.stamp;
                match self.head(chain, &key.key, HEAD_BYTES).await? {
                    None => return Ok(None),
                    Some(next) if next.meta.stamp == old => {
                        return Err(corrupt("blob part is missing"));
                    }
                    Some(next) => head = next,
                }
                continue;
            };
            return Ok(Some(Blob {
                meta: head.meta,
                data,
            }));
        }
        Err(contended())
    }

    fn part_reads(&self, chain: ChainId, key: &[u8], meta: &BlobMeta) -> Vec<Fetch> {
        meta.parts
            .iter()
            .enumerate()
            .map(|(index, &at)| Fetch {
                chain: at,
                range: ReadRange {
                    id: self.table.part(key, meta.stamp, chain, index),
                    offset: 0,
                    len: MAX_VALUE as u32,
                },
            })
            .collect()
    }

    async fn assemble(
        &self,
        chain: ChainId,
        key: &BlobKey,
        meta: &BlobMeta,
        first: Bytes,
    ) -> Result<Option<Bytes>> {
        let data = if meta.parts.is_empty() {
            first
        } else {
            let mut data = BytesMut::with_capacity(meta.len as usize);
            data.extend_from_slice(&first);
            let reads = self.part_reads(chain, &key.key, meta);
            for part in fetch(&self.store, self.config.concurrency, &reads).await {
                let Some(part) = part? else { return Ok(None) };
                data.extend_from_slice(&part.data);
            }
            data.freeze()
        };
        if data.len() as u64 != meta.len || crc32c(&data) != meta.crc32c {
            return Err(corrupt("blob checksum mismatch"));
        }
        Ok(Some(data))
    }

    /// Results follow the input order. Blobs are independent of each other.
    pub async fn write(&self, writes: &[WriteBlob]) -> Vec<Result<Written>> {
        let trees = self.trees(writes.iter().map(|write| &write.key));
        let mut tasks: Vec<Task<'_, _>> = Vec::with_capacity(writes.len());
        for write in writes {
            let tree = &trees[&write.key.root];
            tasks.push(Box::pin(async move {
                write.key.validate()?;
                self.write_one(tree, write).await
            }));
        }
        join_all(self.config.concurrency, tasks).await
    }

    async fn write_one(&self, tree: &[ChainId], write: &WriteBlob) -> Result<Written> {
        let WriteBlob {
            key, data, parent, ..
        } = write;
        if data.len() > MAX_BLOB {
            return Err(invalid("blob exceeds the size limit"));
        }
        if parent.is_some() && key.depth == 0 {
            return Err(invalid("a root blob cannot have a parent"));
        }
        let started = self.stamps.start();
        let slot = self.config.placement.slot(&key.key, key.depth);
        let chain = tree[slot];
        let mut meta = BlobMeta {
            stamp: self.stamps.next(),
            root: key.root.clone(),
            depth: key.depth,
            parent: parent.clone(),
            attrs: write.attrs.clone(),
            len: data.len() as u64,
            crc32c: crc32c_extend(0, data),
            parts: Vec::new(),
        };
        // Each listed part lengthens the record and shortens the inline data.
        let mut head = encode_head(&meta)?;
        loop {
            let rest = data.len() - inline_len(head.len(), data.len());
            let count = rest.div_ceil(MAX_VALUE);
            if count == meta.parts.len() {
                break;
            }
            meta.parts = (1..=count).map(|i| tree[(slot + i) % tree.len()]).collect();
            head = encode_head(&meta)?;
        }
        let inline = inline_len(head.len(), data.len());
        head.extend_from_slice(&data[..inline]);
        let head = Bytes::from(head);

        // A large blob is only worth sending if it can be published.
        let mut old = None;
        if write.overwrite || !meta.parts.is_empty() {
            old = self.head(chain, &key.key, HEAD_BYTES).await?;
            if old.is_some() && !write.overwrite {
                return Ok(Written::Present);
            }
        }
        if !meta.parts.is_empty() {
            let mut tasks: Vec<Task<'_, _>> = Vec::with_capacity(meta.parts.len());
            for (index, &at) in meta.parts.iter().enumerate() {
                let start = inline + index * MAX_VALUE;
                let part = data.slice(start..data.len().min(start + MAX_VALUE));
                let id = self.table.part(&key.key, meta.stamp, chain, index);
                tasks.push(Box::pin(self.store.put(at, id, part, Expect::Absent)));
            }
            let outcomes = join_all(self.config.concurrency, tasks).await;
            if outcomes.contains(&Ok(Decision::Conflict)) {
                // Some of these parts may belong to another blob.
                return Err(ThreeFsError::new(
                    StatusCode::AlreadyExists,
                    "stamp reused, check the client ID and clock",
                ));
            }
            if let Some(error) = outcomes.into_iter().find_map(Result::err) {
                // No head was sent, so nothing can name these parts. On a full
                // disk they would keep others out until they are collected.
                self.discard_parts(chain, &key.key, &meta).await;
                return Err(error);
            }
        }
        for _ in 0..ATTEMPTS {
            if !meta.parts.is_empty() && self.stamps.is_late(started, self.config.orphan_grace) {
                return Err(ThreeFsError::new(
                    StatusCode::TimedOut,
                    "parts may expire before the blob is published",
                ));
            }
            let expect = old
                .as_ref()
                .map_or(Expect::Absent, |old| Expect::Version(old.version));
            let id = self.table.head(&key.key);
            if let Decision::Applied(_) = self.store.put(chain, id, head.clone(), expect).await? {
                if let Some(old) = old {
                    self.discard_parts(chain, &key.key, &old.meta).await;
                }
                return Ok(Written::Stored(meta.stamp));
            }
            if !write.overwrite {
                self.discard_parts(chain, &key.key, &meta).await;
                return Ok(Written::Present);
            }
            old = self.head(chain, &key.key, HEAD_BYTES).await?;
        }
        self.discard_parts(chain, &key.key, &meta).await;
        Err(contended())
    }

    /// Best effort, for parts that no head refers to any more. Whatever this
    /// leaves behind, [`Self::collect`] finds later.
    async fn discard_parts(&self, chain: ChainId, key: &[u8], meta: &BlobMeta) {
        let mut reads = self.part_reads(chain, key, meta);
        for read in &mut reads {
            read.range.len = 1;
        }
        let found = fetch(&self.store, self.config.concurrency, &reads).await;
        let mut tasks: Vec<Task<'_, _>> = Vec::with_capacity(reads.len());
        for (read, found) in reads.into_iter().zip(found) {
            if let Ok(Some(found)) = found {
                let remove = self.store.remove(read.chain, read.range.id, found.version);
                tasks.push(Box::pin(remove));
            }
        }
        join_all(self.config.concurrency, tasks).await;
    }

    /// Remove whatever is present. Returns the removed metadata, if any.
    pub async fn remove(&self, keys: &[BlobKey]) -> Vec<Result<Option<BlobMeta>>> {
        let trees = self.trees(keys.iter());
        let mut tasks: Vec<Task<'_, _>> = Vec::with_capacity(keys.len());
        for key in keys {
            let chain = self.head_chain(&trees[&key.root], key);
            tasks.push(Box::pin(async move {
                key.validate()?;
                for _ in 0..ATTEMPTS {
                    let Some(head) = self.head(chain, &key.key, HEAD_BYTES).await? else {
                        return Ok(None);
                    };
                    let (version, meta) = (head.version, head.meta);
                    if self.remove_head(chain, &key.key, version, &meta).await? {
                        return Ok(Some(meta));
                    }
                }
                Err(contended())
            }));
        }
        join_all(self.config.concurrency, tasks).await
    }

    /// Remove exactly the listed instance. False if it changed meanwhile.
    /// Eviction uses this so that it never drops a blob it did not examine.
    pub async fn remove_listed(&self, blob: &Listed) -> Result<bool> {
        self.remove_head(blob.chain, &blob.key.key, blob.version, &blob.meta)
            .await
    }

    async fn remove_head(
        &self,
        chain: ChainId,
        key: &[u8],
        version: ChunkVer,
        meta: &BlobMeta,
    ) -> Result<bool> {
        let id = self.table.head(key);
        if self.store.remove(chain, id, version).await? == Decision::Conflict {
            return Ok(false);
        }
        self.discard_parts(chain, key, meta).await;
        Ok(true)
    }

    /// Blobs of this table whose head lives on `chain`, in key order. A page
    /// may be empty while `next` is set. Not a snapshot across calls. Chunks
    /// that cannot be read are reported and do not end the listing.
    pub async fn list(
        &self,
        chain: ChainId,
        after: Option<ChunkId>,
        limit: usize,
    ) -> Result<Page<Listed>> {
        self.list_prefix(chain, b"", after, limit).await
    }

    /// [`Self::list`] for the keys that start with `prefix`.
    pub async fn list_prefix(
        &self,
        chain: ChainId,
        prefix: &[u8],
        after: Option<ChunkId>,
        limit: usize,
    ) -> Result<Page<Listed>> {
        if limit == 0 {
            return Err(invalid("expected a nonzero page size"));
        }
        let prefix = [&self.table.head_prefix(), prefix].concat();
        let rows = self
            .store
            .survey(chain, prefix, after, limit, HEAD_BYTES as u32)
            .await?;
        let mut ids = Vec::with_capacity(rows.len());
        let mut found = Vec::with_capacity(rows.len());
        let mut reads = Vec::new();
        for row in rows {
            let head = row.unverified.map(|data| Versioned {
                version: row.version,
                data,
            });
            // The metadata has its own checksum. If that does not hold, only a
            // verified read, maybe of another replica, can say why.
            let blob = head.and_then(|head| self.listed(chain, &row.id, Some(head)).ok());
            if blob.is_none() {
                reads.push(Fetch {
                    chain,
                    range: ReadRange {
                        id: row.id.clone(),
                        offset: 0,
                        len: HEAD_BYTES as u32,
                    },
                });
            }
            found.push(blob);
            ids.push(row.id);
        }
        let answers = fetch(&self.store, self.config.concurrency, &reads).await;
        // One bad chunk fails every read that shared its call.
        let mut tasks: Vec<Task<'_, _>> = Vec::with_capacity(reads.len());
        for (read, answer) in reads.into_iter().zip(answers) {
            tasks.push(Box::pin(async move {
                match answer {
                    Err(_) => fetch(&self.store, 1, &[read]).await.remove(0),
                    answer => answer,
                }
            }));
        }
        let mut answers = join_all(self.config.concurrency, tasks).await.into_iter();
        let mut items = Vec::with_capacity(ids.len());
        let mut failures = Vec::new();
        for (id, blob) in ids.iter().zip(found) {
            let blob = match blob {
                Some(blob) => Ok(blob),
                None => answers
                    .next()
                    .expect("one answer per read")
                    .and_then(|answer| self.listed(chain, id, answer)),
            };
            match blob {
                Ok(blob) => items.extend(blob),
                Err(error) => failures.push((id.clone(), error)),
            }
        }
        Ok(Page {
            items,
            failures,
            next: next_cursor(ids, limit),
        })
    }

    fn listed(
        &self,
        chain: ChainId,
        id: &ChunkId,
        answer: Option<Versioned>,
    ) -> Result<Option<Listed>> {
        let Some(head) = Self::parse(answer)? else {
            return Ok(None);
        };
        let head = head.map_err(|()| corrupt("truncated KVCache head"))?;
        Ok(Some(Listed {
            key: BlobKey {
                key: self.table.parse_head(id)?,
                root: head.meta.root.clone(),
                depth: head.meta.depth,
            },
            meta: head.meta,
            chain,
            chunk: id.clone(),
            version: head.version,
        }))
    }

    /// Remove one page of the blobs on `chain` whose keys start with `prefix`,
    /// with their parts. Writers can go on meanwhile, so blobs written during
    /// the call may stay. Parts of unfinished writes are left to
    /// [`Self::collect`].
    pub async fn clear(
        &self,
        chain: ChainId,
        prefix: &[u8],
        after: Option<ChunkId>,
        limit: usize,
    ) -> Result<Cleared> {
        let page = self.list_prefix(chain, prefix, after, limit).await?;
        let removals = page.items.iter();
        let removals = removals.map(|blob| -> Task<'_, _> { Box::pin(self.remove_listed(blob)) });
        let outcomes = join_all(self.config.concurrency, removals.collect()).await;
        let mut done = Cleared {
            failures: page.failures,
            next: page.next,
            ..Cleared::default()
        };
        for (blob, outcome) in page.items.iter().zip(outcomes) {
            match outcome {
                Ok(true) => {
                    done.removed += 1;
                    done.bytes += blob.meta.len;
                }
                Ok(false) => done.changed += 1,
                Err(error) => done.failures.push((blob.chunk.clone(), error)),
            }
        }
        Ok(done)
    }

    async fn page(
        &self,
        chain: ChainId,
        prefix: Vec<u8>,
        after: Option<ChunkId>,
        limit: usize,
    ) -> Result<Vec<ChunkId>> {
        if limit == 0 {
            return Err(invalid("expected a nonzero page size"));
        }
        self.store.list(chain, prefix, after, limit).await
    }

    /// Remove parts on `chain` left by interrupted writes and removals.
    /// Safe to run at any time and from several clients.
    pub async fn collect(
        &self,
        chain: ChainId,
        after: Option<ChunkId>,
        limit: usize,
    ) -> Result<Collected> {
        let ids = self
            .page(chain, self.table.part_prefix(), after, limit)
            .await?;
        // Fix the age limit before looking at any head.
        let grace = self.config.orphan_grace.as_micros() as u64;
        let oldest = self.stamps.now().saturating_sub(grace);
        let mut failures = Vec::new();
        let mut owners: HashMap<(Bytes, ChainId), Vec<(ChunkId, Stamp)>> = HashMap::new();
        for id in &ids {
            match self.table.parse_part(id) {
                Ok((key, stamp, head)) if stamp.micros() < oldest => owners
                    .entry((key, head))
                    .or_default()
                    .push((id.clone(), stamp)),
                Ok(_) => {}
                Err(error) => failures.push((id.clone(), error)),
            }
        }
        let mut tasks: Vec<Task<'_, _>> = Vec::with_capacity(owners.len());
        for ((key, at), parts) in owners {
            tasks.push(Box::pin(async move {
                // An unreadable head may still name its parts.
                let live = self.head(at, &key, HEAD_BYTES).await;
                let live = live.map(|head| head.map(|head| head.meta.stamp));
                let mut outcomes = Vec::with_capacity(parts.len());
                for (id, stamp) in parts {
                    let removed = match &live {
                        Ok(live) if *live == Some(stamp) => Ok(false),
                        Ok(_) => self.remove_part(chain, &id).await,
                        Err(error) => Err(error.clone()),
                    };
                    outcomes.push((id, removed));
                }
                outcomes
            }));
        }
        let mut removed = 0;
        let outcomes = join_all(self.config.concurrency, tasks).await;
        for (id, outcome) in outcomes.into_iter().flatten() {
            match outcome {
                Ok(gone) => removed += usize::from(gone),
                Err(error) => failures.push((id, error)),
            }
        }
        failures.sort_by(|(a, _), (b, _)| a.cmp(b));
        Ok(Collected {
            scanned: ids.len(),
            removed,
            failures,
            next: next_cursor(ids, limit),
        })
    }

    async fn remove_part(&self, chain: ChainId, id: &ChunkId) -> Result<bool> {
        let range = ReadRange {
            id: id.clone(),
            offset: 0,
            len: 1,
        };
        let read = [Fetch { chain, range }];
        let Some(part) = fetch(&self.store, 1, &read).await.remove(0)? else {
            return Ok(false);
        };
        let decision = self.store.remove(chain, id.clone(), part.version).await?;
        Ok(decision != Decision::Conflict)
    }
}

fn next_cursor(mut ids: Vec<ChunkId>, limit: usize) -> Option<ChunkId> {
    if ids.len() < limit { None } else { ids.pop() }
}
