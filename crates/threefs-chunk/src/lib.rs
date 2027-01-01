//! Local copy-on-write chunk storage for Linux and macOS.
//!
//! A write persists new data, then a WAL record, then publishes the new index
//! entry. Writes of different keys run in parallel. Each of the two syncs
//! covers every write waiting for it. A mutation owns its key throughout, so
//! the log holds operations on a key in the order they were validated.
//! No index guard spans disk I/O. Readers pin old extents independently,
//! including across deletes, compaction and engine shutdown.
//! The log is rewritten in the background once most of it is obsolete.
//!
//! A deferred commit is the one change that shows before it is durable. Its
//! record goes into the next batch of the log, in front of that batch's own
//! records. So anything that builds on the commit follows it in the log. A
//! batch already being written may contain neither, but it cannot concern the
//! same key. Until the record is durable a crash brings back the pending
//! version and the one before it, so the engine keeps both extents.

mod allocator;
mod batch;
mod checkpoint;
mod chunk;
mod classes;
#[cfg(test)]
mod crash_tests;
mod group;
mod movement;
mod patch;
#[cfg(test)]
mod power_tests;
mod recovery;
mod scan;
mod wal;

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fs::{self, File, TryLockError};
#[cfg_attr(test, allow(unused_imports, reason = "tests shadow its methods"))]
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::thread::{self, JoinHandle};

use threefs_core::{
    ChunkId, ChunkVer, ImplementationState, Result, StatusCode, SubsystemInfo, ThreeFsError, crc32c,
};

use allocator::{Allocator, Lease};
pub use allocator::{Position, RESERVE_LIMIT, Space};
pub use batch::Batch;
pub use checkpoint::LogStats;
use checkpoint::Metadata;
use chunk::ExtentFile;
pub use chunk::{BLOCK, BlockSums, Chunk, Unverified};
pub use classes::{EngineConfig, PAGE};
use group::{Group, KeyGates};
use patch::{Layer, Slot};
pub use patch::{MAX_LAYERS, Patch};
use recovery::Recovery;
pub use scan::{SyncEntry, SyncPage};
use wal::{Record, Wal};

fn invalid(message: &str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, message)
}
fn corrupt(message: &str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::ChecksumMismatch, message)
}
fn missing() -> ThreeFsError {
    ThreeFsError::new(StatusCode::NotFound, "chunk not found")
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChunkMeta {
    pub id: ChunkId,
    pub version: ChunkVer,
    /// Of the base extent, if the chunk has been patched.
    pub position: Position,
    pub len: u32,
    pub checksum: u32,
    /// Bytes in the base extent. At most `len`.
    pub(crate) base_len: u32,
    /// Changes since the base was written, oldest first.
    pub(crate) layers: Vec<Layer>,
}

impl ChunkMeta {
    /// Every slot that holds a part of the chunk, with the bytes in use there.
    pub(crate) fn extents(&self) -> impl Iterator<Item = (Position, u32)> + '_ {
        let layers = self.layers.iter().map(|l| (l.position, l.size()));
        std::iter::once((self.position, self.base_len)).chain(layers)
    }

    pub(crate) fn extent_at(&self, at: Position) -> Option<u32> {
        self.extents().find(|e| e.0 == at).map(|e| e.1)
    }
}

#[derive(Default)]
struct Index {
    committed: BTreeMap<ChunkId, Arc<Chunk>>,
    pending: BTreeMap<ChunkId, Arc<Chunk>>,
    locations: BTreeMap<Position, ChunkId>,
    // Log bytes needed to describe the entries above.
    live_bytes: u64,
    // End of the last log record that the entries reflect.
    applied: u64,
    // Commits that the entries reflect but the log does not, oldest first. A
    // key occurs once at most, since its next change writes this one.
    deferred: VecDeque<Deferred>,
}

struct Deferred {
    id: ChunkId,
    // Still the committed version as far as the log is concerned.
    previous: Option<Arc<Chunk>>,
}

/// Bounds the extents held for deferred commits and the work of the batch
/// that writes them. One more commit is durable and takes the rest with it.
const MAX_DEFERRED: usize = 64;

impl Record {
    fn id(&self) -> &ChunkId {
        match self {
            Self::Put(m) | Self::Stage(m) | Self::Move(m) => &m.id,
            Self::Patch(m) => &m.id,
            Self::Commit(id) | Self::Discard(id) | Self::Remove(id) => id,
        }
    }
}

impl Index {
    fn validate_write(&self, id: &ChunkId, version: ChunkVer) -> Result<()> {
        if self.pending.contains_key(id) {
            return Err(ThreeFsError::new(
                StatusCode::TransactionConflict,
                "pending chunk update",
            ));
        }
        if self
            .committed
            .get(id)
            .is_some_and(|old| old.meta.version >= version)
        {
            return Err(ThreeFsError::new(
                StatusCode::VersionMismatch,
                "stale chunk version",
            ));
        }
        Ok(())
    }

    fn staged(&self, id: &ChunkId, version: ChunkVer) -> Result<Arc<Chunk>> {
        let chunk = self.pending.get(id).ok_or_else(missing)?;
        if chunk.meta.version != version {
            return Err(ThreeFsError::new(
                StatusCode::VersionMismatch,
                "wrong pending version",
            ));
        }
        Ok(chunk.clone())
    }

    /// Return the entry that `chunk` replaces.
    fn insert(&mut self, chunk: Arc<Chunk>, pending: bool) -> Option<Arc<Chunk>> {
        let id = chunk.meta.id.clone();
        for (at, _) in chunk.meta.extents() {
            self.locations.insert(at, id.clone());
        }
        self.live_bytes += wal::entry_size(&chunk.meta);
        let index = if pending {
            &mut self.pending
        } else {
            &mut self.committed
        };
        let old = index.insert(id, chunk);
        if let Some(old) = &old {
            self.forget(&old.meta);
        }
        old
    }

    fn forget(&mut self, meta: &ChunkMeta) {
        self.live_bytes -= wal::entry_size(meta);
        // Versions of a key can share extents.
        let others = [&self.committed, &self.pending].map(|index| index.get(&meta.id));
        for (at, _) in meta.extents() {
            let mut others = others.iter().flatten();
            if !others.any(|chunk| chunk.meta.extent_at(at).is_some()) {
                self.locations.remove(&at);
            }
        }
    }

    /// Return the committed version that a commit replaces.
    fn resolve(&mut self, id: &ChunkId, commit: bool) -> Result<Option<Arc<Chunk>>> {
        let staged = self.pending.remove(id).ok_or_else(missing)?;
        self.forget(&staged.meta);
        Ok(if commit {
            // Puts back what it needs of that.
            self.insert(staged, false)
        } else {
            None
        })
    }

    fn remove(&mut self, id: &ChunkId) -> Result<()> {
        if self.pending.contains_key(id) {
            return Err(ThreeFsError::new(
                StatusCode::TransactionConflict,
                "pending chunk update",
            ));
        }
        let old = self.committed.remove(id).ok_or_else(missing)?;
        self.forget(&old.meta);
        Ok(())
    }
}

struct Storage {
    file: Arc<ExtentFile>,
    config: EngineConfig,
    allocator: Allocator,
    // Shared while claiming a slot, exclusive while truncating free regions.
    layout: RwLock<()>,
    // Lower bound of the file size, raised before use and cut under `layout`.
    len: AtomicU64,
    grow: Mutex<()>,
    // Held while chunks move or free regions give their blocks back. Whoever
    // holds it must not wait for a key, since the owner of that key may be
    // waiting here for a slot.
    moving: Mutex<()>,
}

impl Storage {
    fn chunk(
        &self,
        meta: ChunkMeta,
        base: Arc<Slot>,
        upper: Vec<Arc<Slot>>,
        written: bool,
    ) -> Arc<Chunk> {
        debug_assert_eq!(meta.layers.len(), upper.len());
        Arc::new(Chunk {
            written,
            meta,
            base,
            upper,
            file: self.file.clone(),
        })
    }

    fn slot(&self, lease: Lease) -> Arc<Slot> {
        Arc::new(Slot {
            offset: self.config.offset(lease.position()),
            _lease: lease,
        })
    }

    /// Claim a slot and make sure that the file covers it.
    fn claim(&self, lease: impl FnOnce(&Allocator) -> Result<Lease>) -> Result<Lease> {
        let _layout = self.layout.read().unwrap();
        let lease = lease(&self.allocator)?;
        let end = (u64::from(lease.position().region) + 1) * self.config.region_size();
        if self.len.load(Ordering::Acquire) < end {
            let _grow = self.grow.lock().unwrap();
            if self.len.load(Ordering::Acquire) < end {
                self.file.set_len(end)?;
                self.len.store(end, Ordering::Release);
            }
        }
        #[cfg(test)]
        crash_tests::cut("allocated");
        Ok(lease)
    }

    /// Write the bytes without syncing them.
    fn write(
        &self,
        id: ChunkId,
        version: ChunkVer,
        data: &[u8],
        lease: Lease,
    ) -> Result<Arc<Chunk>> {
        let position = lease.position();
        let meta = ChunkMeta {
            id,
            version,
            position,
            len: data.len() as u32,
            checksum: crc32c(data),
            base_len: data.len() as u32,
            layers: Vec::new(),
        };
        let base = self.write_slot(data, lease)?;
        Ok(self.chunk(meta, base, Vec::new(), true))
    }

    fn write_slot(&self, data: &[u8], lease: Lease) -> Result<Arc<Slot>> {
        let slot = self.slot(lease);
        self.file.write_all_at(data, slot.offset)?;
        #[cfg(test)]
        crash_tests::cut("data_written");
        Ok(slot)
    }
}

/// A log record together with the extent it refers to, if any.
struct Publication {
    record: Record,
    chunk: Option<Arc<Chunk>>,
}

impl Publication {
    /// Of an extent that holds the whole version.
    fn whole(chunk: Arc<Chunk>, pending: bool) -> Self {
        let meta = chunk.meta.clone();
        let record = if pending {
            Record::Stage(meta)
        } else {
            Record::Put(meta)
        };
        Self {
            record,
            chunk: Some(chunk),
        }
    }
}

#[derive(Default)]
#[repr(align(128))]
struct LookupShard(RwLock<HashMap<ChunkId, Arc<Chunk>>>);

const LOOKUP_SHARDS: usize = 256;

/// Durable data without a record. See [`ChunkEngine::prepare`].
#[derive(Debug)]
pub struct Prepared {
    chunk: Arc<Chunk>,
    /// The version that it changes, unless it is complete by itself.
    base: Option<patch::Base>,
}

impl Prepared {
    pub fn meta(&self) -> &ChunkMeta {
        &self.chunk.meta
    }

    /// See [`Chunk::block_sums`].
    pub fn block_sums(&self, data: &[u8]) -> Option<BlockSums> {
        self.chunk.block_sums(data)
    }
}

/// A local store. Clone an Arc to share it. Opening a second writer on the
/// same files is rejected even if only old read handles are still alive.
pub struct ChunkEngine {
    storage: Arc<Storage>,
    // Committed entries again, for `get` alone. Even uncontended readers of
    // one lock serialize on its cache line, so spread keys over many.
    lookup: Box<[LookupShard]>,
    metadata: Arc<Metadata>,
    // The latest background upkeep of both files, running or finished.
    rewriter: Mutex<Option<JoinHandle<()>>>,
    keys: KeyGates,
    data_syncs: Group<()>,
    // An empty list only waits for the deferred commits.
    log_syncs: Group<Vec<Publication>>,
    // Extents that an ambiguous log write may own after recovery. Holding
    // them keeps a concurrent write from reusing their slots.
    quarantine: Mutex<Vec<Publication>>,
}

impl std::fmt::Debug for ChunkEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChunkEngine")
            .field("config", &self.storage.config)
            .finish_non_exhaustive()
    }
}

impl ChunkEngine {
    pub fn open(root: &Path) -> Result<Self> {
        Self::open_with_config(root, EngineConfig::default())
    }

    pub fn open_with_config(root: &Path, config: EngineConfig) -> Result<Self> {
        config.validate()?;
        fs::create_dir_all(root)?;
        let path = root.join("extents.bin");
        let log = root.join("metadata.wal");
        if !path.try_exists()? && log.try_exists()? {
            return Err(corrupt("missing extent file"));
        }
        let file = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)?;
        file.try_lock().map_err(|err| match err {
            TryLockError::WouldBlock => {
                ThreeFsError::new(StatusCode::Unavailable, "engine already open")
            }
            TryLockError::Error(err) => err.into(),
        })?;
        let file = ExtentFile::new(file, &path)?;
        let len = file.metadata()?.len();
        if len != 0 && (!log.try_exists()? || log.metadata()?.len() < wal::FILE_HEADER as u64) {
            return Err(corrupt("missing chunk WAL"));
        }
        let storage = Storage {
            file: Arc::new(file),
            config,
            allocator: Allocator::new(config),
            layout: RwLock::default(),
            len: AtomicU64::new(len),
            grow: Mutex::default(),
            moving: Mutex::default(),
        };
        Metadata::discard_unfinished(root)?;
        let mut recovery = Recovery::new(config);
        let wal = Wal::open(root, config, |record| {
            recovery
                .replay(record)
                .map_err(|_| corrupt("inconsistent chunk WAL"))
        })?;
        let mut index = recovery
            .finish(&storage)
            .map_err(|_| corrupt("inconsistent chunk WAL"))?;
        index.applied = wal.offset;
        // Compaction can remove entire trailing regions. Only surviving
        // mappings need to point into the current file.
        if index
            .locations
            .last_key_value()
            .is_some_and(|(pos, _)| (u64::from(pos.region) + 1) * config.region_size() > len)
        {
            return Err(corrupt("truncated extent file"));
        }
        let covered = len.div_ceil(config.region_size());
        let covered = covered.min(config.regions.into()) as u32;
        storage.allocator.recovered(covered);
        File::open(root)?.sync_all()?;
        if let Some(parent) = root.canonicalize()?.parent() {
            File::open(parent)?.sync_all()?;
        }
        let engine = Self {
            storage: Arc::new(storage),
            lookup: (0..LOOKUP_SHARDS).map(|_| LookupShard::default()).collect(),
            metadata: Arc::new(Metadata::new(root, config, index, wal)?),
            rewriter: Mutex::default(),
            keys: KeyGates::default(),
            data_syncs: Group::default(),
            log_syncs: Group::default(),
            quarantine: Mutex::default(),
        };
        for (id, chunk) in &engine.metadata.index.read().unwrap().committed {
            let mut shard = engine.shard(id).0.write().unwrap();
            shard.insert(id.clone(), chunk.clone());
        }
        // A log from before a crash, or from a version without compaction.
        if engine.metadata.due(&engine.metadata.index.read().unwrap()) {
            engine.upkeep_in_background();
        }
        Ok(engine)
    }

    fn shard(&self, id: &ChunkId) -> &LookupShard {
        &self.lookup[crc32c(id.as_bytes()) as usize % LOOKUP_SHARDS]
    }

    /// Reject new work once a sync has failed. Neither the log tail nor the
    /// page cache can be trusted again. Reopening rereads both files.
    pub fn ensure_healthy(&self) -> Result<()> {
        self.metadata.ensure_healthy()
    }

    /// Persist every extent written before this call.
    fn sync_data(&self) -> Result<()> {
        self.data_syncs.submit((), |_| {
            // A failed sync can mark other writers' dirty pages clean. A later
            // success would say nothing about them.
            self.ensure_healthy()?;
            self.storage.file.sync_data().inspect_err(|_| {
                self.metadata.failed.store(true, Ordering::Release);
            })?;
            Ok(())
        })?;
        #[cfg(test)]
        crash_tests::cut("data_synced");
        Ok(())
    }

    /// Log a validated change and make it visible. The caller owns the key.
    fn publish(&self, record: Record, chunk: Option<Arc<Chunk>>) -> Result<()> {
        self.log(vec![Publication { record, chunk }])
    }

    /// Write every commit deferred before this call. Afterwards they are as
    /// durable as those of [`Self::commit`], and the versions they replaced no
    /// longer take up space.
    pub fn flush(&self) -> Result<()> {
        self.ensure_healthy()?;
        if self.metadata.index.read().unwrap().deferred.is_empty() {
            return Ok(());
        }
        self.log(Vec::new())
    }

    fn log(&self, changes: Vec<Publication>) -> Result<()> {
        self.log_syncs.submit(changes, |batch| {
            self.ensure_healthy()?;
            let batch: Vec<_> = batch.into_iter().flatten().collect();
            let mut wal = self.metadata.writer.lock().expect("chunk writer poisoned");
            // A change in this batch was validated before the batch began, so
            // any commit that it builds on is in here.
            let deferred: Vec<_> = {
                let index = self.metadata.index.read().unwrap();
                let ids = index.deferred.iter().map(|d| d.id.clone());
                ids.map(Record::Commit).collect()
            };
            if deferred.is_empty() && batch.is_empty() {
                return Ok(());
            }
            let records = deferred.iter().chain(batch.iter().map(|p| &p.record));
            if let Err(error) = wal.append(records) {
                // The deferred commits stay queued and so keep their extents.
                self.metadata.failed.store(true, Ordering::Release);
                self.quarantine.lock().unwrap().extend(batch);
                return Err(error);
            }
            #[cfg(test)]
            crash_tests::cut("wal_synced");
            let mut index = self.metadata.index.write().unwrap();
            for Publication { record, chunk } in batch {
                self.apply(&mut index, record, chunk);
            }
            // Others may have queued more meanwhile. Only now can the slots of
            // the replaced versions be used again.
            index.deferred.drain(..deferred.len());
            index.applied = wal.offset;
            let due = self.metadata.due(&index);
            drop(index);
            let due = due || self.storage.allocator.is_stale(self.stale_limit());
            drop(wal);
            if due {
                self.upkeep_in_background();
            }
            #[cfg(test)]
            crash_tests::cut("published");
            Ok(())
        })
    }

    fn apply(&self, index: &mut Index, record: Record, chunk: Option<Arc<Chunk>>) {
        const OWNED: &str = "checked while owning the key";
        match &record {
            Record::Put(_) | Record::Move(_) => drop(index.insert(chunk.expect(OWNED), false)),
            Record::Stage(_) => drop(index.insert(chunk.expect(OWNED), true)),
            Record::Patch(patch) => drop(index.insert(chunk.expect(OWNED), patch.pending)),
            Record::Commit(id) => drop(index.resolve(id, true).expect(OWNED)),
            Record::Discard(id) => drop(index.resolve(id, false).expect(OWNED)),
            Record::Remove(id) => index.remove(id).expect(OWNED),
        }
        self.show(index, record.id());
    }

    /// Let `get` see the committed version in `index`.
    fn show(&self, index: &Index, id: &ChunkId) {
        let mut shard = self.shard(id).0.write().unwrap();
        match index.committed.get(id) {
            Some(chunk) => shard.insert(id.clone(), chunk.clone()),
            None => shard.remove(id),
        };
    }

    /// Retrieves the locally committed version. A replicated read must resolve
    /// dirty state against the chain tail before deciding which version to use.
    pub fn get(&self, id: &ChunkId) -> Result<Arc<Chunk>> {
        self.shard(id)
            .0
            .read()
            .unwrap()
            .get(id)
            .cloned()
            .ok_or_else(missing)
    }

    /// Pin an uncommitted version for replication and recovery only.
    /// Never expose these bytes as a locally committed read.
    pub fn pending(&self, id: &ChunkId) -> Option<Arc<Chunk>> {
        self.metadata.index.read().unwrap().pending.get(id).cloned()
    }

    pub fn is_current(&self, id: &ChunkId, cached: &Weak<Chunk>) -> bool {
        self.metadata
            .index
            .read()
            .unwrap()
            .committed
            .get(id)
            .is_some_and(|current| cached.ptr_eq(&Arc::downgrade(current)))
    }

    pub fn config(&self) -> EngineConfig {
        self.storage.config
    }

    pub fn used_slots(&self) -> usize {
        self.storage.allocator.used()
    }

    pub fn active_regions(&self) -> usize {
        self.storage.allocator.active_regions()
    }

    /// Room by what the engine has given out. The disk below may have less.
    pub fn space(&self) -> Space {
        self.storage.allocator.space()
    }

    /// Bytes that new chunks of each class could take, from the smallest to the
    /// largest one. Not limited by the disk below. Unlike [`Space::free`] this
    /// leaves out holes that are too small for them and too few to make room by
    /// moving chunks. Chunks that are in use at the moment can still be in the
    /// way.
    pub fn room(&self) -> Vec<u64> {
        self.storage.allocator.room()
    }

    pub fn put(&self, id: ChunkId, version: ChunkVer, data: &[u8]) -> Result<Arc<Chunk>> {
        self.write(id, version, data, false, false)
    }

    /// Durably prepare a version without publishing it to ordinary readers.
    pub fn stage(&self, id: ChunkId, version: ChunkVer, data: &[u8]) -> Result<Arc<Chunk>> {
        self.write(id, version, data, true, false)
    }

    /// Like [`Self::put`], for data that later lets space be freed, such as a
    /// tombstone that replaces a value. If no other slot is left, it goes into
    /// a region that is kept free for this purpose alone, or into any slot
    /// that is large enough. Only the first helps data of more than
    /// [`RESERVE_LIMIT`] bytes, so that behaves like `put`.
    ///
    /// Each such write should soon free a slot of at least its own size, or it
    /// will use up the reserve.
    pub fn put_from_reserve(
        &self,
        id: ChunkId,
        version: ChunkVer,
        data: &[u8],
    ) -> Result<Arc<Chunk>> {
        self.write(id, version, data, false, true)
    }

    /// Like [`Self::stage`], with the space of [`Self::put_from_reserve`].
    pub fn stage_from_reserve(
        &self,
        id: ChunkId,
        version: ChunkVer,
        data: &[u8],
    ) -> Result<Arc<Chunk>> {
        self.write(id, version, data, true, true)
    }

    fn write(
        &self,
        id: ChunkId,
        version: ChunkVer,
        data: &[u8],
        pending: bool,
        reserve: bool,
    ) -> Result<Arc<Chunk>> {
        self.check_write(&id, data)?;
        let _key = self.keys.lock(&id);
        self.metadata
            .index
            .read()
            .unwrap()
            .validate_write(&id, version)?;
        let lease = self.allocate(data.len() as u32, reserve)?;
        let chunk = self.persist(id.clone(), version, data, lease)?;
        self.enter(chunk, pending)
    }

    fn check_write(&self, id: &ChunkId, data: &[u8]) -> Result<()> {
        if !(1..=u16::MAX as usize).contains(&id.as_bytes().len())
            || data.len() > self.storage.config.max_chunk as usize
        {
            return Err(invalid("invalid chunk id or oversized data"));
        }
        self.ensure_healthy()
    }

    /// Write an extent and sync it. Nothing refers to it yet.
    fn persist(
        &self,
        id: ChunkId,
        version: ChunkVer,
        data: &[u8],
        lease: Lease,
    ) -> Result<Arc<Chunk>> {
        let chunk = self.storage.write(id, version, data, lease)?;
        self.sync_data()?;
        Ok(chunk)
    }

    /// Log an extent whose data is durable. The caller owns the key and has
    /// validated the version.
    fn enter(&self, chunk: Arc<Chunk>, pending: bool) -> Result<Arc<Chunk>> {
        self.log(vec![Publication::whole(chunk.clone(), pending)])?;
        Ok(chunk)
    }

    /// Write and sync the data of a version, but no record of it. No reader,
    /// scan or later opening of the engine can see it. Dropping the result
    /// frees its slot. Any number can exist for one key, and none of them
    /// keeps the key from being written. Since the data may never be used, it
    /// gets a slot only if one is there already, unlike that of other writes.
    pub fn prepare(&self, id: ChunkId, version: ChunkVer, data: &[u8]) -> Result<Prepared> {
        self.check_write(&id, data)?;
        let lease = self.claim(data.len() as u32, false)?;
        let chunk = self.persist(id, version, data, lease)?;
        Ok(Prepared { chunk, base: None })
    }

    /// Like [`Self::put`], with data that is durable already.
    pub fn put_prepared(&self, prepared: Prepared) -> Result<Arc<Chunk>> {
        self.write_prepared(prepared, false)
    }

    /// Like [`Self::stage`], with data that is durable already.
    pub fn stage_prepared(&self, prepared: Prepared) -> Result<Arc<Chunk>> {
        self.write_prepared(prepared, true)
    }

    fn write_prepared(&self, prepared: Prepared, pending: bool) -> Result<Arc<Chunk>> {
        self.check_prepared(&prepared)?;
        let _key = self.keys.lock(&prepared.chunk.meta.id);
        let (change, chunk) = self.entry(&prepared, pending)?;
        self.log(vec![change])?;
        Ok(chunk)
    }

    fn check_prepared(&self, prepared: &Prepared) -> Result<()> {
        if !Arc::ptr_eq(&prepared.chunk.file, &self.storage.file) {
            return Err(invalid("prepared by another engine"));
        }
        self.ensure_healthy()
    }

    /// The change that makes prepared data a version of its key. The caller owns
    /// the key.
    fn entry(&self, prepared: &Prepared, pending: bool) -> Result<(Publication, Arc<Chunk>)> {
        let Prepared { chunk, base } = prepared;
        let id = &chunk.meta.id;
        self.metadata
            .index
            .read()
            .unwrap()
            .validate_write(id, chunk.meta.version)?;
        match base {
            // The base may have moved in the meantime.
            Some(base) => self.patch_entry(&*self.patchable(id, *base)?, chunk, pending),
            None => Ok((Publication::whole(chunk.clone(), pending), chunk.clone())),
        }
    }

    /// Durably make a staged version the committed one.
    pub fn commit(&self, id: &ChunkId, version: ChunkVer) -> Result<Arc<Chunk>> {
        self.ensure_healthy()?;
        let _key = self.keys.lock(id);
        let staged = self.committable(id, version)?;
        self.publish(Record::Commit(id.clone()), None)?;
        Ok(staged)
    }

    /// Like [`Self::commit`], but return as soon as readers can see the new
    /// version. The next change of any key also writes this commit, as does
    /// [`Self::flush`] and closing the engine. A crash before that brings the
    /// version back as pending, over an intact previous one. So use this only
    /// if the caller can then find out that the version was decided.
    pub fn commit_deferred(&self, id: &ChunkId, version: ChunkVer) -> Result<Arc<Chunk>> {
        self.ensure_healthy()?;
        let _key = self.keys.lock(id);
        let staged = self.committable(id, version)?;
        let mut index = self.metadata.index.write().unwrap();
        if index.deferred.len() >= MAX_DEFERRED {
            drop(index);
            self.publish(Record::Commit(id.clone()), None)?;
            return Ok(staged);
        }
        self.defer(&mut index, id)?;
        Ok(staged)
    }

    /// Like [`Self::commit_deferred`], but give up with `None` rather than
    /// wait for the owner of the key or for the disk. Otherwise nothing has
    /// changed, and `commit_deferred` tells what is wrong, if anything is.
    pub fn try_commit_deferred(&self, id: &ChunkId, version: ChunkVer) -> Option<Arc<Chunk>> {
        self.ensure_healthy().ok()?;
        let _key = self.keys.try_lock(id)?;
        let mut index = self.metadata.index.write().unwrap();
        if index.deferred.len() >= MAX_DEFERRED {
            return None;
        }
        let staged = index.staged(id, version).ok()?;
        // See `committable`.
        if !staged.written {
            return None;
        }
        self.defer(&mut index, id).ok()?;
        Some(staged)
    }

    /// Commit the staged version and leave its record to a later batch. The
    /// caller owns the key.
    fn defer(&self, index: &mut Index, id: &ChunkId) -> Result<()> {
        let previous = index.resolve(id, true)?;
        self.show(index, id);
        index.deferred.push_back(Deferred {
            id: id.clone(),
            previous,
        });
        Ok(())
    }

    /// Durably commit a version whose stored bytes may be damaged or unreadable.
    /// `data` are
    /// the same bytes from elsewhere, for instance another replica that already
    /// committed this version. Fails with `ChecksumMismatch` if they differ in
    /// length or checksum from what was written here. Repeating it is safe, and
    /// also restores a version that is committed already.
    pub fn commit_from(&self, id: &ChunkId, version: ChunkVer, data: &[u8]) -> Result<Arc<Chunk>> {
        self.ensure_healthy()?;
        let _key = self.keys.lock(id);
        let (old, pending) = {
            let index = self.metadata.index.read().unwrap();
            let pending = index.pending.get(id).cloned();
            let staged = pending.is_some();
            let old = pending.or_else(|| index.committed.get(id).cloned());
            (old.ok_or_else(missing)?, staged)
        };
        if old.meta.version != version {
            return Err(ThreeFsError::new(
                StatusCode::VersionMismatch,
                "wrong version to restore",
            ));
        }
        if old.meta.len as usize != data.len() || old.meta.checksum != crc32c(data) {
            return Err(corrupt("different data for the same chunk version"));
        }
        let new = match old.read() {
            Err(_) => {
                // It releases the slot of the damaged bytes.
                let lease = self.allocate(data.len() as u32, true)?;
                Some(self.persist(id.clone(), version, data, lease)?)
            }
            Ok(_) => None,
        };
        // A crash between these records leaves a damaged committed version. It
        // still has its number, so nothing can take its place unnoticed.
        if pending {
            self.publish(Record::Commit(id.clone()), None)?;
        }
        let Some(new) = new else {
            return Ok(old);
        };
        self.publish(Record::Move(new.meta.clone()), Some(new.clone()))?;
        Ok(new)
    }

    /// Commits that a crash would still undo.
    pub fn deferred_commits(&self) -> usize {
        self.metadata.index.read().unwrap().deferred.len()
    }

    /// The caller owns the key.
    fn committable(&self, id: &ChunkId, version: ChunkVer) -> Result<Arc<Chunk>> {
        let staged = self.metadata.index.read().unwrap().staged(id, version)?;
        // Catch corruption of a recovered extent before making it visible.
        // One staged by this engine would come straight back from the page
        // cache, and every later read checks it anyway.
        if !staged.written {
            staged.read()?;
        }
        Ok(staged)
    }

    pub fn discard(&self, id: &ChunkId, version: ChunkVer) -> Result<()> {
        self.ensure_healthy()?;
        let _key = self.keys.lock(id);
        self.metadata.index.read().unwrap().staged(id, version)?;
        self.publish(Record::Discard(id.clone()), None)
    }

    pub fn remove(&self, id: &ChunkId) -> Result<()> {
        self.ensure_healthy()?;
        let _key = self.keys.lock(id);
        {
            let index = self.metadata.index.read().unwrap();
            if index.pending.contains_key(id) {
                return Err(ThreeFsError::new(
                    StatusCode::TransactionConflict,
                    "pending chunk update",
                ));
            }
            if !index.committed.contains_key(id) {
                return Err(missing());
            }
        }
        self.publish(Record::Remove(id.clone()), None)
    }

    /// Remove these chunks together, except for those that have a write in
    /// progress or another version by now. Returns how many there were. A crash
    /// can leave any number of them.
    pub fn forget(&self, chunks: &[(ChunkId, ChunkVer)]) -> Result<usize> {
        self.ensure_healthy()?;
        let mut chunks: Vec<_> = chunks.iter().collect();
        // Nobody else waits for one key while it owns another.
        chunks.sort_unstable();
        chunks.dedup_by_key(|(id, _)| id);
        let _keys: Vec<_> = chunks.iter().map(|(id, _)| self.keys.lock(id)).collect();
        let changes: Vec<_> = {
            let index = self.metadata.index.read().unwrap();
            let current = chunks.iter().filter(|(id, version)| {
                let committed = index.committed.get(id);
                committed.is_some_and(|chunk| chunk.meta.version == *version)
                    && !index.pending.contains_key(id)
            });
            let remove = |(id, _): &&(ChunkId, ChunkVer)| Publication {
                record: Record::Remove(id.clone()),
                chunk: None,
            };
            current.map(remove).collect()
        };
        let count = changes.len();
        if count > 0 {
            self.log(changes)?;
        }
        Ok(count)
    }

    /// Startup inventory. Resolve each entry using the authoritative chain
    /// decision. Reopening alone never promotes a staged write.
    pub fn handle_uncommitted_chunks(&self, prefix: &[u8]) -> Vec<ChunkMeta> {
        self.metadata
            .index
            .read()
            .unwrap()
            .pending
            .range(ChunkId::new(prefix)..)
            .take_while(|(id, _)| id.as_bytes().starts_with(prefix))
            .map(|(_, chunk)| chunk.meta.clone())
            .collect()
    }

    /// Each discard is durable individually. After interruption the operation
    /// can be repeated on the remaining entries.
    pub fn discard_uncommitted_chunks(&self, prefix: &[u8]) -> Result<usize> {
        let mut discarded = 0;
        for meta in self.handle_uncommitted_chunks(prefix) {
            match self.discard(&meta.id, meta.version) {
                Ok(()) => discarded += 1,
                // Another caller resolved this entry after the inventory.
                Err(error)
                    if matches!(
                        error.code(),
                        StatusCode::NotFound | StatusCode::VersionMismatch
                    ) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(discarded)
    }

    pub fn sync_page(
        &self,
        prefix: &[u8],
        start: Option<&ChunkId>,
        max_rows: usize,
        max_bytes: usize,
    ) -> Result<SyncPage> {
        let index = self.metadata.index.read().unwrap();
        scan::scan(
            &index.committed,
            &index.pending,
            prefix,
            start,
            max_rows,
            max_bytes,
        )
    }

    /// Like [`Self::sync_page`] from the last record to the first. Covers IDs
    /// strictly before `before`. Resume by passing `next`, which here is the
    /// last ID of this page.
    pub fn sync_page_back(
        &self,
        prefix: &[u8],
        before: Option<&ChunkId>,
        max_rows: usize,
        max_bytes: usize,
    ) -> Result<SyncPage> {
        let index = self.metadata.index.read().unwrap();
        scan::scan_back(
            &index.committed,
            &index.pending,
            prefix,
            before,
            max_rows,
            max_bytes,
        )
    }

    /// Replace the metadata log with one that holds only live entries. The
    /// engine does this by itself once most of the log is obsolete. Reads and
    /// writes keep running. Return after the new log is durable.
    pub fn compact_log(&self) -> Result<LogStats> {
        self.metadata.rewrite()?;
        Ok(self.log_stats())
    }

    pub fn log_stats(&self) -> LogStats {
        self.metadata.stats()
    }

    /// Rewrite the log and give back the blocks of free regions, as needed.
    fn upkeep_in_background(&self) {
        let mut rewriter = self.rewriter.lock().unwrap();
        if rewriter.as_ref().is_some_and(|r| !r.is_finished()) {
            return;
        }
        if rewriter.take().is_some_and(|r| r.join().is_err()) {
            self.metadata.postpone(ThreeFsError::new(
                StatusCode::Internal,
                "log rewrite panicked",
            ));
            return;
        }
        let (metadata, storage) = (self.metadata.clone(), self.storage.clone());
        let limit = self.stale_limit();
        let upkeep = move || {
            metadata.rewrite_if_due();
            // An error can wait. The next pass or a compaction meets it too.
            let _ = storage.release_blocks(&metadata, u32::MAX, limit);
        };
        match thread::Builder::new()
            .name("chunk-upkeep".into())
            .spawn(upkeep)
        {
            Ok(handle) => *rewriter = Some(handle),
            Err(error) => self.metadata.postpone(error.into()),
        }
    }

    /// Run one maintenance pass in the background. Join to observe I/O errors.
    pub fn compact_background(self: &Arc<Self>) -> std::io::Result<JoinHandle<Result<usize>>> {
        let engine = self.clone();
        thread::Builder::new()
            .name("chunk-compact".into())
            .spawn(move || engine.compact_once())
    }
}

impl Drop for ChunkEngine {
    fn drop(&mut self) {
        // Best effort. Nothing is lost that the caller may rely on.
        let intact = !self.metadata.writer.is_poisoned() && !self.metadata.index.is_poisoned();
        if intact && !thread::panicking() {
            let _ = self.flush();
        }
        // The next owner of the directory must not see a late rename.
        self.metadata.stop.store(true, Ordering::Release);
        if let Some(rewriter) = self.rewriter.get_mut().unwrap().take() {
            let _ = rewriter.join();
        }
    }
}

#[must_use]
pub const fn subsystem_info() -> SubsystemInfo {
    SubsystemInfo {
        crate_name: "threefs-chunk",
        upstream_path: "src/storage/chunk_engine",
        target_phase: "Phase 2",
        state: ImplementationState::Implemented,
    }
}
