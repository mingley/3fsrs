//! Local copy-on-write chunk storage for Linux and macOS.
//!
//! A single writer persists new data, then a WAL record, then publishes the
//! new index entry. No index guard spans disk I/O. Readers pin old extents
//! independently, including across deletes, compaction and engine shutdown.

mod allocator;
#[cfg(test)]
mod crash_tests;
mod scan;
mod wal;

use std::collections::BTreeMap;
use std::fs::{self, File, TryLockError};
use std::io::ErrorKind;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard, RwLock, Weak};
use std::thread::{self, JoinHandle};

use threefs_core::{
    ChunkId, ChunkVer, ImplementationState, Result, StatusCode, SubsystemInfo, ThreeFsError, crc32c,
};

pub use allocator::Position;
use allocator::{Allocator, Lease};
pub use scan::{SyncEntry, SyncPage};
use wal::{Record, Wal};

pub const CHUNKS_PER_GROUP: usize = 256;

fn invalid(message: &str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, message)
}
fn corrupt(message: &str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::ChecksumMismatch, message)
}
fn missing() -> ThreeFsError {
    ThreeFsError::new(StatusCode::NotFound, "chunk not found")
}

/// One size class per engine directory. Use separate directories for different
/// classes. Small powers of two are useful for fault and exhaustion tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EngineConfig {
    pub slot_size: u32,
    pub groups: u32,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            slot_size: 64 * 1024,
            groups: 1024,
        }
    }
}

impl EngineConfig {
    fn group_bytes(self) -> u64 {
        u64::from(self.slot_size) * CHUNKS_PER_GROUP as u64
    }

    fn offset(self, pos: Position) -> u64 {
        u64::from(pos.group) * self.group_bytes() + u64::from(pos.slot) * u64::from(self.slot_size)
    }

    fn validate(self) -> Result<()> {
        if !self.slot_size.is_power_of_two()
            || self.slot_size > 64 * 1024 * 1024
            || self.groups == 0
            || u64::from(self.groups) > i64::MAX as u64 / self.group_bytes()
        {
            return Err(invalid("invalid slot size or group count"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChunkMeta {
    pub id: ChunkId,
    pub version: ChunkVer,
    pub position: Position,
    pub len: u32,
    pub checksum: u32,
}

// An overlapping fork/exec may temporarily inherit a duplicate descriptor.
// Release the advisory lock at the last local pin instead of waiting for
// another process to close its inherited descriptor at exec.
#[derive(Debug)]
struct ExtentFile(File);

impl std::ops::Deref for ExtentFile {
    type Target = File;
    fn deref(&self) -> &File {
        &self.0
    }
}

impl Drop for ExtentFile {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

/// Immutable handle. The allocation and process lock outlive the index entry
/// if a reader keeps this handle after the chunk is replaced.
#[derive(Debug)]
pub struct Chunk {
    meta: ChunkMeta,
    offset: u64,
    _lease: Lease,
    file: Arc<ExtentFile>,
}

impl Chunk {
    pub fn meta(&self) -> &ChunkMeta {
        &self.meta
    }

    /// Verify before returning any bytes to the caller.
    pub fn read(&self) -> Result<Vec<u8>> {
        let mut data = vec![0; self.meta.len as usize];
        if let Err(error) = self.file.read_exact_at(&mut data, self.offset) {
            return Err(if error.kind() == ErrorKind::UnexpectedEof {
                corrupt("truncated chunk extent")
            } else {
                error.into()
            });
        }
        if crc32c(&data) != self.meta.checksum {
            return Err(corrupt("chunk CRC32C mismatch"));
        }
        Ok(data)
    }
}

#[derive(Default)]
struct Index {
    committed: BTreeMap<ChunkId, Arc<Chunk>>,
    pending: BTreeMap<ChunkId, Arc<Chunk>>,
    locations: BTreeMap<Position, ChunkId>,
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

    fn insert(&mut self, chunk: Arc<Chunk>, pending: bool) {
        let id = chunk.meta.id.clone();
        self.locations.insert(chunk.meta.position, id.clone());
        let index = if pending {
            &mut self.pending
        } else {
            &mut self.committed
        };
        if let Some(old) = index.insert(id, chunk) {
            self.locations.remove(&old.meta.position);
        }
    }

    fn resolve(&mut self, id: &ChunkId, commit: bool) -> Result<()> {
        let staged = self.pending.remove(id).ok_or_else(missing)?;
        if commit {
            self.insert(staged, false);
        } else {
            self.locations.remove(&staged.meta.position);
        }
        Ok(())
    }

    fn remove(&mut self, id: &ChunkId) -> Result<()> {
        if self.pending.contains_key(id) {
            return Err(ThreeFsError::new(
                StatusCode::TransactionConflict,
                "pending chunk update",
            ));
        }
        let old = self.committed.remove(id).ok_or_else(missing)?;
        self.locations.remove(&old.meta.position);
        Ok(())
    }

    fn replay(&mut self, record: Record, storage: &Storage) -> Result<()> {
        let pending = matches!(record, Record::Stage(_));
        match &record {
            Record::Put(m) | Record::Stage(m) => self.validate_write(&m.id, m.version)?,
            Record::Move(m) => {
                let old = &self.committed.get(&m.id).ok_or_else(missing)?.meta;
                if m.version != old.version || m.len != old.len || m.checksum != old.checksum {
                    return Err(corrupt("relocation changed chunk contents"));
                }
            }
            Record::Commit(id) => return self.resolve(id, true),
            Record::Discard(id) => return self.resolve(id, false),
            Record::Remove(id) => return self.remove(id),
        }
        let (Record::Put(meta) | Record::Stage(meta) | Record::Move(meta)) = record else {
            unreachable!()
        };
        if meta.len > storage.config.slot_size || meta.id.as_bytes().is_empty() {
            return Err(corrupt("invalid persisted chunk metadata"));
        }
        let lease = storage.allocator.reserve(meta.position)?;
        self.insert(storage.chunk(meta, lease), pending);
        Ok(())
    }
}

struct Storage {
    file: Arc<ExtentFile>,
    config: EngineConfig,
    allocator: Allocator,
}

impl Storage {
    fn chunk(&self, meta: ChunkMeta, lease: Lease) -> Arc<Chunk> {
        Arc::new(Chunk {
            offset: self.config.offset(meta.position),
            meta,
            _lease: lease,
            file: self.file.clone(),
        })
    }

    fn write(
        &self,
        id: ChunkId,
        version: ChunkVer,
        data: &[u8],
        lease: Lease,
    ) -> Result<Arc<Chunk>> {
        let position = lease.position();
        let end = (u64::from(position.group) + 1) * self.config.group_bytes();
        if self.file.metadata()?.len() < end {
            self.file.set_len(end)?;
        }
        #[cfg(test)]
        crash_tests::cut("allocated");
        let meta = ChunkMeta {
            id,
            version,
            position,
            len: data.len() as u32,
            checksum: crc32c(data),
        };
        self.file.write_all_at(data, self.config.offset(position))?;
        #[cfg(test)]
        crash_tests::cut("data_written");
        self.file.sync_all()?;
        #[cfg(test)]
        crash_tests::cut("data_synced");
        Ok(self.chunk(meta, lease))
    }
}

/// A local store. Clone an Arc to share it. Opening a second writer on the
/// same files is rejected even if only old read handles are still alive.
pub struct ChunkEngine {
    storage: Storage,
    index: RwLock<Index>,
    writer: Mutex<Wal>,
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
            .open(path)?;
        file.try_lock().map_err(|err| match err {
            TryLockError::WouldBlock => {
                ThreeFsError::new(StatusCode::Unavailable, "engine already open")
            }
            TryLockError::Error(err) => err.into(),
        })?;
        let file = ExtentFile(file);
        let len = file.metadata()?.len();
        if len != 0 && (!log.try_exists()? || log.metadata()?.len() < wal::FILE_HEADER as u64) {
            return Err(corrupt("missing chunk WAL"));
        }
        let storage = Storage {
            file: Arc::new(file),
            config,
            allocator: Allocator::new(config.groups),
        };
        let mut index = Index::default();
        let wal = Wal::open(root, config.slot_size, config.groups, |record| {
            index
                .replay(record, &storage)
                .map_err(|_| corrupt("inconsistent chunk WAL"))
        })?;
        // Compaction can remove entire trailing groups. Only surviving
        // mappings need to point into the current file.
        if index
            .locations
            .last_key_value()
            .is_some_and(|(pos, _)| (u64::from(pos.group) + 1) * config.group_bytes() > len)
        {
            return Err(corrupt("truncated extent file"));
        }
        File::open(root)?.sync_all()?;
        if let Some(parent) = root.canonicalize()?.parent() {
            File::open(parent)?.sync_all()?;
        }
        Ok(Self {
            storage,
            index: RwLock::new(index),
            writer: Mutex::new(wal),
        })
    }

    fn writer(&self) -> Result<MutexGuard<'_, Wal>> {
        let guard = self.writer.lock().expect("chunk writer poisoned");
        // An ambiguous WAL write could own any newly reserved position.
        // Freeze all writes (including reuse) until recovery decides.
        guard.ensure_healthy()?;
        Ok(guard)
    }

    fn publish(&self, wal: &mut Wal, record: Record, apply: impl FnOnce(&mut Index)) -> Result<()> {
        wal.append(&record)?;
        #[cfg(test)]
        crash_tests::cut("wal_synced");
        apply(&mut self.index.write().unwrap());
        #[cfg(test)]
        crash_tests::cut("published");
        Ok(())
    }

    /// Retrieves the locally committed version. A replicated read must resolve
    /// dirty state against the chain tail before deciding which version to use.
    pub fn get(&self, id: &ChunkId) -> Result<Arc<Chunk>> {
        self.index
            .read()
            .unwrap()
            .committed
            .get(id)
            .cloned()
            .ok_or_else(missing)
    }

    /// Pin an uncommitted version for replication and recovery only.
    /// Never expose these bytes as a locally committed read.
    pub fn pending(&self, id: &ChunkId) -> Option<Arc<Chunk>> {
        self.index.read().unwrap().pending.get(id).cloned()
    }

    pub fn is_current(&self, id: &ChunkId, cached: &Weak<Chunk>) -> bool {
        self.index
            .read()
            .unwrap()
            .committed
            .get(id)
            .is_some_and(|current| cached.ptr_eq(&Arc::downgrade(current)))
    }

    pub fn used_slots(&self) -> usize {
        self.storage.allocator.used()
    }

    pub fn active_groups(&self) -> usize {
        self.storage.allocator.active_groups()
    }

    pub fn put(&self, id: ChunkId, version: ChunkVer, data: &[u8]) -> Result<Arc<Chunk>> {
        self.write(id, version, data, false)
    }

    /// Durably prepare a version without publishing it to ordinary readers.
    pub fn stage(&self, id: ChunkId, version: ChunkVer, data: &[u8]) -> Result<Arc<Chunk>> {
        self.write(id, version, data, true)
    }

    fn write(
        &self,
        id: ChunkId,
        version: ChunkVer,
        data: &[u8],
        pending: bool,
    ) -> Result<Arc<Chunk>> {
        if !(1..=u16::MAX as usize).contains(&id.as_bytes().len())
            || data.len() > self.storage.config.slot_size as usize
        {
            return Err(invalid("invalid chunk id or oversized data"));
        }
        let mut wal = self.writer()?;
        self.index.read().unwrap().validate_write(&id, version)?;
        let chunk = self
            .storage
            .write(id, version, data, self.storage.allocator.allocate()?)?;
        let record = if pending {
            Record::Stage(chunk.meta.clone())
        } else {
            Record::Put(chunk.meta.clone())
        };
        self.publish(&mut wal, record, |index| {
            index.insert(chunk.clone(), pending)
        })?;
        Ok(chunk)
    }

    pub fn commit(&self, id: &ChunkId, version: ChunkVer) -> Result<Arc<Chunk>> {
        let mut wal = self.writer()?;
        let staged = self.index.read().unwrap().staged(id, version)?;
        // Catch corruption of a pending extent before making it visible.
        staged.read()?;
        self.publish(&mut wal, Record::Commit(id.clone()), |index| {
            index.resolve(id, true).expect("checked under writer lock");
        })?;
        Ok(staged)
    }

    pub fn discard(&self, id: &ChunkId, version: ChunkVer) -> Result<()> {
        let mut wal = self.writer()?;
        self.index.read().unwrap().staged(id, version)?;
        self.publish(&mut wal, Record::Discard(id.clone()), |index| {
            index.resolve(id, false).expect("checked under writer lock");
        })
    }

    pub fn remove(&self, id: &ChunkId) -> Result<()> {
        let mut wal = self.writer()?;
        {
            let index = self.index.read().unwrap();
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
        self.publish(&mut wal, Record::Remove(id.clone()), |index| {
            index.remove(id).expect("checked under writer lock");
        })
    }

    /// Startup inventory. Resolve each entry using the authoritative chain
    /// decision. Reopening alone never promotes a staged write.
    pub fn handle_uncommitted_chunks(&self, prefix: &[u8]) -> Vec<ChunkMeta> {
        self.index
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
        let mut wal = self.writer()?;
        let pending = self.handle_uncommitted_chunks(prefix);
        for meta in &pending {
            self.publish(&mut wal, Record::Discard(meta.id.clone()), |index| {
                index
                    .resolve(&meta.id, false)
                    .expect("checked under writer lock");
            })?;
        }
        Ok(pending.len())
    }

    pub fn sync_page(
        &self,
        prefix: &[u8],
        start: Option<&ChunkId>,
        max_rows: usize,
        max_bytes: usize,
    ) -> Result<SyncPage> {
        let index = self.index.read().unwrap();
        scan::scan(
            &index.committed,
            &index.pending,
            prefix,
            start,
            max_rows,
            max_bytes,
        )
    }

    /// Move committed chunks down into holes. Revalidate each candidate under
    /// the writer lock and release it between moves to let foreground writes run.
    pub fn compact_once(&self) -> Result<usize> {
        let mut moved = 0;
        // Visit at most one group per short index read. A large store must
        // not allocate a vector of every live position to start a pass.
        let mut upper = Position {
            group: self.storage.config.groups,
            slot: 0,
        };
        'groups: loop {
            let candidates = {
                let index = self.index.read().unwrap();
                let mut iter = index.locations.range(..upper).rev().peekable();
                let Some((last, _)) = iter.peek() else {
                    break;
                };
                if last.group == 0 {
                    break;
                }
                upper.group = last.group;
                iter.take_while(|(pos, _)| pos.group == upper.group)
                    .map(|(pos, _)| *pos)
                    .collect::<Vec<_>>()
            };
            for pos in candidates {
                let mut wal = self.writer()?;
                let old = {
                    let index = self.index.read().unwrap();
                    let Some(id) = index.locations.get(&pos) else {
                        continue;
                    };
                    let Some(chunk) = index.committed.get(id) else {
                        continue;
                    };
                    if chunk.meta.position != pos || index.pending.contains_key(id) {
                        continue;
                    }
                    chunk.clone()
                };
                // This position is live, so failure means no lower group has
                // a usable hole. Lower source positions cannot help either.
                let Some(lease) = self.storage.allocator.relocate(pos) else {
                    break 'groups;
                };
                let new = self.storage.write(
                    old.meta.id.clone(),
                    old.meta.version,
                    &old.read()?,
                    lease,
                )?;
                self.publish(&mut wal, Record::Move(new.meta.clone()), |index| {
                    index.insert(new, false)
                })?;
                moved += 1;
            }
        }
        // Truncate only groups with no leases, including on retired versions.
        let _writer = self.writer()?;
        let groups = self
            .storage
            .allocator
            .highest_group()
            .map_or(0, |n| u64::from(n) + 1);
        let end = groups * self.storage.config.group_bytes();
        if self.storage.file.metadata()?.len() > end {
            self.storage.file.set_len(end)?;
            #[cfg(test)]
            crash_tests::cut("truncated");
            self.storage.file.sync_all()?;
            #[cfg(test)]
            crash_tests::cut("truncate_synced");
        }
        Ok(moved)
    }

    /// Run one maintenance pass in the background. Join to observe I/O errors.
    pub fn compact_background(self: &Arc<Self>) -> std::io::Result<JoinHandle<Result<usize>>> {
        let engine = self.clone();
        thread::Builder::new()
            .name("chunk-compact".into())
            .spawn(move || engine.compact_once())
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
