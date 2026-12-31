//! Striped file contents: maps byte ranges of one inode to chunks.
//!
//! A chunk may be absent or shorter than the layout's chunk size. Whatever
//! follows its stored bytes reads as zero if the file continues further on.
//! Storage alone therefore knows the exact end of a file: it is the end of
//! its last chunk. Each chunk is read and written atomically. A range that
//! spans chunks is not, as in the reference implementation.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock, Weak};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use threefs_core::{
    ChainId, ChainTableId, ChainTableVersion, ChunkId, InodeId, Result, StatusCode, ThreeFsError,
};
use threefs_proto::services::{
    ChainRef, Inode, Layout, StripeMap, file_chunk_id, parse_file_chunk_id,
};
use threefs_storage::{MAX_VALUE, ReadRange};
use tokio::sync::Notify;

use super::combine::Combiner;
use crate::codec::{corrupt, invalid};
use crate::store::{Fetch, FileStore, Task, Versioned, fetch, join_all};

const PAGE: usize = 256;

type Tables = BTreeMap<(ChainTableId, ChainTableVersion), Vec<ChainId>>;

/// Chain tables from the cluster's routing information. Clones share them, so
/// a new version reaches every client that was built from this value.
#[derive(Debug, Clone, Default)]
pub struct ChainTables(Arc<Shared>);

#[derive(Debug, Default)]
struct Shared {
    tables: RwLock<Tables>,
    /// Asks the task that keeps the tables current, if there is one.
    wanted: Arc<Notify>,
    followed: AtomicBool,
}

/// How long to wait for a table version that is not known yet.
const TABLE_WAIT: Duration = Duration::from_secs(10);

pub(crate) struct WeakTables(Weak<Shared>);

impl WeakTables {
    pub fn upgrade(&self) -> Option<ChainTables> {
        self.0.upgrade().map(ChainTables)
    }
}

impl ChainTables {
    pub fn insert(&self, id: ChainTableId, version: ChainTableVersion, chains: Vec<ChainId>) {
        let mut tables = self.0.tables.write().expect("chain table lock");
        tables.insert((id, version), chains);
    }

    /// The chains of the newest known version of a table.
    #[must_use]
    pub fn newest(&self, id: ChainTableId) -> Option<Vec<ChainId>> {
        self.history(id).pop()
    }

    /// The chains of every known version of a table, from the oldest.
    #[must_use]
    pub fn history(&self, id: ChainTableId) -> Vec<Vec<ChainId>> {
        let tables = self.0.tables.read().expect("chain table lock");
        let all = (id, ChainTableVersion(0))..=(id, ChainTableVersion(u32::MAX));
        tables
            .range(all)
            .map(|(_, chains)| chains.clone())
            .collect()
    }

    /// Every chain in the newest known version of any table.
    pub(crate) fn chains(&self) -> Vec<ChainId> {
        let tables = self.0.tables.read().expect("chain table lock");
        // Versions of one table follow each other in order.
        let newest: BTreeMap<_, _> = tables
            .iter()
            .map(|((id, _), chains)| (id, chains))
            .collect();
        let chains: BTreeSet<_> = newest.into_values().flatten().copied().collect();
        chains.into_iter().collect()
    }

    /// The caller promises to fetch new tables whenever this is notified.
    pub(crate) fn follower(&self) -> Arc<Notify> {
        self.0.followed.store(true, Ordering::Relaxed);
        Arc::clone(&self.0.wanted)
    }

    pub(crate) fn downgrade(&self) -> WeakTables {
        WeakTables(Arc::downgrade(&self.0))
    }

    pub fn resolve(&self, at: ChainRef) -> Result<ChainId> {
        let tables = self.0.tables.read().expect("chain table lock");
        tables
            .get(&(at.table, at.table_version))
            .and_then(|chains| Some(chains[at.position(chains.len())?]))
            .ok_or_else(|| {
                ThreeFsError::new(
                    StatusCode::VersionMismatch,
                    "chain table version is not known here",
                )
            })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadOutcome {
    pub data: Bytes,
    /// Some requested bytes were absent from storage. Before `data` is taken
    /// as reaching the end of the file, or its zeros as a hole, the caller
    /// has to make sure that the length it passed was current.
    pub sparse: bool,
}

/// The contents of one file. Cheap to keep for as long as the file is open.
#[derive(Debug, Clone)]
pub struct FileData {
    inode: InodeId,
    layout: Layout,
    /// Chain of each stripe position, resolved once.
    chains: Vec<ChainId>,
}

/// The chain of each stripe position.
fn known_stripe(layout: &Layout, tables: &ChainTables) -> Result<Vec<ChainId>> {
    if layout.chunk_size as usize > MAX_VALUE {
        return Err(invalid("file chunk size exceeds the storage chunk limit"));
    }
    let map = StripeMap::new(layout)?;
    map.chains(u64::MAX).map(|at| tables.resolve(at)).collect()
}

/// Waits for a chain table that the managers may have published a moment ago.
pub(super) async fn stripe(layout: &Layout, tables: &ChainTables) -> Result<Vec<ChainId>> {
    let end = Instant::now() + TABLE_WAIT;
    loop {
        match known_stripe(layout, tables) {
            Err(error)
                if error.code() == StatusCode::VersionMismatch
                    && tables.0.followed.load(Ordering::Relaxed)
                    && Instant::now() < end =>
            {
                tables.0.wanted.notify_one();
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            result => return result,
        }
    }
}

/// The part of a byte range that falls into one chunk.
struct Piece {
    chunk: u32,
    /// Offset within the chunk.
    offset: u32,
    /// Offset within the requested range.
    start: usize,
    len: usize,
}

/// A read that is ready to be sent.
pub(super) struct Plan {
    pieces: Vec<Piece>,
    pub reads: Vec<Fetch>,
    offset: u64,
    len: usize,
}

impl Plan {
    /// Put the answers to all of `reads` together. `length` is the file length
    /// as far as known.
    pub fn finish(
        &self,
        answers: impl IntoIterator<Item = Result<Option<Versioned>>>,
        length: u64,
    ) -> Result<ReadOutcome> {
        let (pieces, offset, len) = (&self.pieces, self.offset, self.len);
        let mut parts = Vec::with_capacity(pieces.len());
        for answer in answers {
            parts.push(answer?.map(|found| found.data).unwrap_or_default());
        }
        // The file reaches at least to the last stored byte.
        let stored = pieces
            .iter()
            .zip(&parts)
            .filter(|(_, part)| !part.is_empty())
            .map(|(piece, part)| piece.start + part.len())
            .max()
            .unwrap_or(0);
        let known = length.saturating_sub(offset).min(len as u64) as usize;
        let total = stored.max(known);
        let sparse = pieces
            .iter()
            .zip(&parts)
            .any(|(piece, part)| part.len() < piece.len);
        if let [part] = &parts[..]
            && part.len() == total
        {
            return Ok(ReadOutcome {
                data: part.clone(),
                sparse,
            });
        }
        let mut data = BytesMut::with_capacity(total);
        for (piece, part) in pieces.iter().zip(&parts) {
            if piece.start >= total {
                break;
            }
            data.resize(piece.start, 0);
            data.extend_from_slice(part);
        }
        data.resize(total, 0);
        Ok(ReadOutcome {
            data: data.freeze(),
            sparse,
        })
    }
}

impl FileData {
    /// Like [`Self::new`], but waits for a chain table that the managers may
    /// have published a moment ago.
    pub async fn resolve(inode: &Inode, tables: &ChainTables) -> Result<Self> {
        let chains = stripe(&inode.file()?.layout, tables).await?;
        Self::with(inode, chains)
    }

    pub fn new(inode: &Inode, tables: &ChainTables) -> Result<Self> {
        Self::with(inode, known_stripe(&inode.file()?.layout, tables)?)
    }

    fn with(inode: &Inode, chains: Vec<ChainId>) -> Result<Self> {
        Ok(Self {
            inode: inode.id,
            chains,
            layout: inode.file()?.layout.clone(),
        })
    }

    /// Differs once the file has moved to another layout.
    pub(super) fn version(&self) -> u16 {
        self.layout.version
    }

    fn chain(&self, chunk: u32) -> ChainId {
        self.chains[self.layout.slot(chunk) as usize]
    }

    fn id(&self, chunk: u32) -> ChunkId {
        file_chunk_id(self.inode, self.layout.version, chunk)
    }

    fn prefix(&self) -> Vec<u8> {
        let mut prefix = self.id(0).as_bytes().to_vec();
        prefix.truncate(prefix.len() - size_of::<u32>());
        prefix
    }

    /// Distinct chains, because positions wrap around in a small table.
    fn distinct_chains(&self) -> Vec<ChainId> {
        let mut chains = self.chains.clone();
        chains.sort_unstable();
        chains.dedup();
        chains
    }

    fn index(&self, id: &ChunkId) -> Result<u32> {
        parse_file_chunk_id(id)
            .filter(|(inode, version, _)| (*inode, *version) == (self.inode, self.layout.version))
            .map(|(_, _, chunk)| chunk)
            .ok_or_else(|| corrupt("malformed file chunk key"))
    }

    fn split(&self, offset: u64, len: usize) -> Result<Vec<Piece>> {
        if len == 0 {
            return Ok(Vec::new());
        }
        let end = offset
            .checked_add(len as u64)
            .ok_or_else(|| ThreeFsError::new(StatusCode::FileTooLarge, "range overflows"))?;
        self.layout.chunk_index(end - 1)?;
        let size = u64::from(self.layout.chunk_size);
        let mut pieces = Vec::new();
        let mut at = offset;
        while at < end {
            let within = at % size;
            let len = (size - within).min(end - at);
            pieces.push(Piece {
                chunk: self.layout.chunk_index(at)?,
                offset: within as u32,
                start: (at - offset) as usize,
                len: len as usize,
            });
            at += len;
        }
        Ok(pieces)
    }

    /// The pieces of a range, and the storage reads for them.
    pub(super) fn plan(&self, offset: u64, len: usize) -> Result<Plan> {
        let pieces = self.split(offset, len)?;
        let fetch = |piece: &Piece| Fetch {
            chain: self.chain(piece.chunk),
            range: ReadRange {
                id: self.id(piece.chunk),
                offset: piece.offset,
                len: piece.len as u32,
            },
        };
        let reads = pieces.iter().map(fetch).collect();
        Ok(Plan {
            pieces,
            reads,
            offset,
            len,
        })
    }

    /// Read up to `len` bytes. `length` is the file length as far as known.
    /// Bytes that storage holds beyond it are returned too, since another
    /// writer may have added them.
    pub async fn read<S: FileStore>(
        &self,
        store: &S,
        concurrency: usize,
        offset: u64,
        len: usize,
        length: u64,
    ) -> Result<ReadOutcome> {
        let plan = self.plan(offset, len)?;
        plan.finish(fetch(store, concurrency, &plan.reads).await, length)
    }

    /// Write all bytes. On an error, any of the chunks may have changed.
    pub async fn write<S: FileStore>(
        &self,
        store: &S,
        concurrency: usize,
        offset: u64,
        data: Bytes,
    ) -> Result<()> {
        let send = |chunk, offset, data| -> Task<'_, _> {
            Box::pin(store.write(self.chain(chunk), self.id(chunk), offset, data))
        };
        self.write_with(concurrency, offset, data, send).await
    }

    /// Like [`Self::write`], but shares updates with other writes that go
    /// through the same `combiner`. Full chunks from `stripe_from` on may
    /// become stripes.
    pub(super) async fn write_combined<S: FileStore + 'static>(
        &self,
        store: &Arc<S>,
        combiner: &Combiner,
        concurrency: usize,
        stripe_from: Option<u64>,
        offset: u64,
        data: Bytes,
    ) -> Result<()> {
        let send = |chunk, offset, data| -> Task<'_, _> {
            let (chain, id) = (self.chain(chunk), self.id(chunk));
            let store = Arc::clone(store);
            let size = self.layout.chunk_size;
            let start = u64::from(chunk) * u64::from(size);
            let large = stripe_from.is_some_and(|from| start >= from);
            Box::pin(combiner.write(chunk, offset, data, move |offset, data| {
                let full = offset == 0 && data.len() == size as usize;
                Box::pin(async move {
                    if large && full {
                        store.write_full(chain, id, data).await
                    } else {
                        store.write(chain, id, offset, data).await
                    }
                })
            }))
        };
        self.write_with(concurrency, offset, data, send).await
    }

    async fn write_with<'a>(
        &self,
        concurrency: usize,
        offset: u64,
        data: Bytes,
        send: impl Fn(u32, u32, Bytes) -> Task<'a, Result<()>>,
    ) -> Result<()> {
        let tasks = self
            .split(offset, data.len())?
            .into_iter()
            .map(|piece| {
                let part = data.slice(piece.start..piece.start + piece.len);
                send(piece.chunk, piece.offset, part)
            })
            .collect();
        join_all(concurrency, tasks).await.into_iter().collect()
    }

    /// Cut or extend the stored contents to exactly `length`. Later chunks go
    /// before the last one is cut, so an interrupted call can be repeated.
    pub async fn truncate<S: FileStore>(
        &self,
        store: &S,
        concurrency: usize,
        length: u64,
    ) -> Result<()> {
        let last = match length.checked_sub(1) {
            Some(end) => Some(self.layout.chunk_index(end)?),
            None => None,
        };
        // Any chain of the stripe may hold later chunks, because the caller's
        // idea of the old length can be out of date.
        let mut tasks: Vec<Task<'_, _>> = Vec::new();
        for chain in self.distinct_chains() {
            tasks.push(Box::pin(self.remove_after(store, concurrency, chain, last)));
        }
        for outcome in join_all(concurrency, tasks).await {
            outcome?;
        }
        if let Some(chunk) = last {
            let start = u64::from(chunk) * u64::from(self.layout.chunk_size);
            let size = (length - start) as u32;
            store
                .resize(self.chain(chunk), self.id(chunk), size)
                .await?;
        }
        Ok(())
    }

    /// Remove the chunks that start at these offsets, if they exist.
    pub(super) async fn discard<S: FileStore>(
        &self,
        store: &S,
        concurrency: usize,
        starts: &[u64],
    ) -> Result<()> {
        let mut tasks: Vec<Task<'_, _>> = Vec::with_capacity(starts.len());
        for &start in starts {
            let chunk = self.layout.chunk_index(start)?;
            tasks.push(Box::pin(store.discard(self.chain(chunk), self.id(chunk))));
        }
        join_all(concurrency, tasks).await.into_iter().collect()
    }

    async fn remove_after<S: FileStore>(
        &self,
        store: &S,
        concurrency: usize,
        chain: ChainId,
        last: Option<u32>,
    ) -> Result<()> {
        let mut after = last.map(|chunk| self.id(chunk));
        loop {
            let ids = store.list(chain, self.prefix(), after, PAGE).await?;
            let more = ids.len() >= PAGE;
            after = ids.last().cloned();
            let mut tasks: Vec<Task<'_, _>> = Vec::with_capacity(ids.len());
            for id in ids {
                tasks.push(Box::pin(store.discard(chain, id)));
            }
            for outcome in join_all(concurrency, tasks).await {
                outcome?;
            }
            if !more {
                return Ok(());
            }
        }
    }

    /// The exact length according to storage. Asks every chain of the stripe.
    pub async fn stored_length<S: FileStore>(&self, store: &S, concurrency: usize) -> Result<u64> {
        let mut tasks: Vec<Task<'_, _>> = Vec::new();
        for chain in self.distinct_chains() {
            tasks.push(Box::pin(store.last(chain, self.prefix())));
        }
        let mut length = 0;
        for found in join_all(concurrency, tasks).await {
            if let Some((id, size)) = found? {
                let start = u64::from(self.index(&id)?) * u64::from(self.layout.chunk_size);
                length = length.max(start + u64::from(size));
            }
        }
        Ok(length)
    }
}
