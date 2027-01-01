//! Writes of several keys on one thread, with one sync for all their data and
//! one for their log records. Each sleep on a sync costs two thread switches,
//! which is more than a small write costs otherwise.

use std::mem;
use std::sync::Arc;

use threefs_core::{ChunkId, ChunkVer, Result};

use crate::group::KeyGuard;
use crate::{Chunk, ChunkEngine, Patch, Prepared, Publication};

/// See [`ChunkEngine::batch`].
///
/// To add a write never waits, so the batch cannot block on a key that it holds
/// itself, nor make others wait for one that is busy. A write that would have
/// to wait is refused, and so is one that fails by itself. It then has changed
/// nothing, and the method of the engine for a single write tells what is
/// wrong with it, if anything is.
///
/// The batch owns the keys of its writes until it is dropped. Dropping it
/// before [`Self::publish`] undoes everything.
pub struct Batch<'a> {
    engine: &'a ChunkEngine,
    changes: Vec<Publication>,
    chunks: Vec<Arc<Chunk>>,
    prepared: Vec<Prepared>,
    keys: Vec<KeyGuard<'a>>,
    unsynced: bool,
}

impl ChunkEngine {
    pub fn batch(&self) -> Batch<'_> {
        Batch {
            engine: self,
            changes: Vec::new(),
            chunks: Vec::new(),
            prepared: Vec::new(),
            keys: Vec::new(),
            unsynced: false,
        }
    }
}

impl<'a> Batch<'a> {
    /// Add what [`ChunkEngine::put`] does, or [`ChunkEngine::stage`] if
    /// `pending`. `reserve` makes that [`ChunkEngine::put_from_reserve`] or
    /// [`ChunkEngine::stage_from_reserve`]. Returns whether it was added.
    #[must_use]
    pub fn write(
        &mut self,
        id: &'a ChunkId,
        version: ChunkVer,
        data: &[u8],
        pending: bool,
        reserve: bool,
    ) -> bool {
        self.try_write(id, version, data, pending, reserve)
            .is_some()
    }

    fn try_write(
        &mut self,
        id: &'a ChunkId,
        version: ChunkVer,
        data: &[u8],
        pending: bool,
        reserve: bool,
    ) -> Option<()> {
        self.engine.check_write(id, data).ok()?;
        let key = self.engine.keys.try_lock(id)?;
        {
            let index = self.engine.metadata.index.read().unwrap();
            index.validate_write(id, version).ok()?;
        }
        let chunk = self.store(id, version, data, reserve)?;
        self.change(key, Publication::whole(chunk.clone(), pending), chunk);
        Some(())
    }

    /// Write the bytes into a slot that is free right now.
    fn store(
        &mut self,
        id: &ChunkId,
        version: ChunkVer,
        data: &[u8],
        reserve: bool,
    ) -> Option<Arc<Chunk>> {
        let lease = self.engine.claim(data.len() as u32, reserve).ok()?;
        let storage = &self.engine.storage;
        let chunk = storage.write(id.clone(), version, data, lease).ok()?;
        self.unsynced = true;
        Some(chunk)
    }

    fn change(&mut self, key: KeyGuard<'a>, change: Publication, chunk: Arc<Chunk>) {
        self.keys.push(key);
        self.changes.push(change);
        self.chunks.push(chunk);
    }

    /// Add what [`ChunkEngine::put_patch`] does, or [`ChunkEngine::stage_patch`]
    /// if `pending`, unless the chunk has to be written whole. Returns whether
    /// it was added.
    #[must_use]
    pub fn write_patch(&mut self, id: &'a ChunkId, patch: &Patch, pending: bool) -> bool {
        self.try_write_patch(id, patch, pending).is_some()
    }

    fn try_write_patch(&mut self, id: &'a ChunkId, patch: &Patch, pending: bool) -> Option<()> {
        self.engine.ensure_healthy().ok()?;
        let key = self.engine.keys.try_lock(id)?;
        let prepared = self.store_patch(id, patch)?;
        let (change, chunk) = self.engine.entry(&prepared, pending).ok()?;
        self.change(key, change, chunk);
        Some(())
    }

    fn store_patch(&mut self, id: &ChunkId, patch: &Patch) -> Option<Prepared> {
        let current = self.engine.patchable(id, patch.base()).ok()?;
        let prepared = self.engine.try_write_layer(&current, patch)?;
        self.unsynced = true;
        Some(prepared)
    }

    /// Add what [`ChunkEngine::prepare_patch`] does, unless the chunk has to be
    /// written whole. Returns whether it was added.
    #[must_use]
    pub fn prepare_patch(&mut self, id: &ChunkId, patch: &Patch) -> bool {
        if self.engine.ensure_healthy().is_err() {
            return false;
        }
        let prepared = self.store_patch(id, patch);
        let added = prepared.is_some();
        self.prepared.extend(prepared);
        added
    }

    /// Add what [`ChunkEngine::put_prepared`] does, or
    /// [`ChunkEngine::stage_prepared`] if `pending`. `id` is the key of
    /// `prepared`, which comes back if it was not added.
    #[must_use]
    pub fn write_prepared(
        &mut self,
        id: &'a ChunkId,
        prepared: Prepared,
        pending: bool,
    ) -> Option<Prepared> {
        let added = self.try_write_prepared(id, &prepared, pending);
        added.is_none().then_some(prepared)
    }

    fn try_write_prepared(
        &mut self,
        id: &'a ChunkId,
        prepared: &Prepared,
        pending: bool,
    ) -> Option<()> {
        if *id != prepared.chunk.meta.id {
            return None;
        }
        self.engine.check_prepared(prepared).ok()?;
        let key = self.engine.keys.try_lock(id)?;
        let (change, chunk) = self.engine.entry(prepared, pending).ok()?;
        self.change(key, change, chunk);
        Some(())
    }

    /// Add what [`ChunkEngine::prepare`] does. Returns whether it was added.
    #[must_use]
    pub fn prepare(&mut self, id: &ChunkId, version: ChunkVer, data: &[u8]) -> bool {
        if self.engine.check_write(id, data).is_err() {
            return false;
        }
        let chunk = self.store(id, version, data, false);
        let added = chunk.is_some();
        let data = chunk.map(|chunk| Prepared { chunk, base: None });
        self.prepared.extend(data);
        added
    }

    /// Make the data of everything added so far durable. Returns what was only
    /// prepared, in the order in which it was added. After an error drop the
    /// batch.
    pub fn sync(&mut self) -> Result<Vec<Prepared>> {
        if self.unsynced {
            self.engine.sync_data()?;
            self.unsynced = false;
        }
        Ok(mem::take(&mut self.prepared))
    }

    /// Log all writes together and make them visible. Returns their chunks in
    /// the order in which they were added. An error concerns all of them, and a
    /// crash can keep any number.
    pub fn publish(&mut self) -> Result<Vec<Arc<Chunk>>> {
        self.sync()?;
        if !self.changes.is_empty() {
            self.engine.log(mem::take(&mut self.changes))?;
        }
        Ok(mem::take(&mut self.chunks))
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::PathBuf;

    use threefs_core::{StatusCode, crc32c};

    use super::*;
    use crate::{EngineConfig, MAX_DEFERRED};

    const CONFIG: EngineConfig = EngineConfig {
        max_chunk: 16 << 10,
        regions: 3,
    };

    struct Scratch(PathBuf);

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn open(name: &str) -> (Scratch, ChunkEngine) {
        let name = format!("3fsrs-batch-{name}-{}", std::process::id());
        let dir = Scratch(std::env::temp_dir().join(name));
        let _ = fs::remove_dir_all(&dir.0);
        let engine = ChunkEngine::open_with_config(&dir.0, CONFIG).unwrap();
        (dir, engine)
    }

    fn key(n: u32) -> ChunkId {
        ChunkId::new(n.to_be_bytes())
    }

    fn patch<'a>(old: &[u8], new: &[u8], changes: &'a [(u32, &'a [u8])]) -> Patch<'a> {
        Patch {
            base: ChunkVer(1),
            base_checksum: crc32c(old),
            version: ChunkVer(2),
            len: new.len() as u32,
            checksum: crc32c(new),
            changes,
        }
    }

    #[test]
    fn a_bad_write_is_refused_and_the_others_go_on() {
        let (_dir, db) = open("bad");
        let keys: Vec<_> = (0..6).map(key).collect();
        db.put(key(1), ChunkVer(3), b"newer").unwrap();
        db.stage(key(2), ChunkVer(1), b"undecided").unwrap();
        db.put(key(5), ChunkVer(1), b"old").unwrap();
        let busy = db.keys.lock(&keys[3]);
        let mut batch = db.batch();
        let mut put =
            |n: usize, version, data: &[u8]| batch.write(&keys[n], version, data, false, false);
        assert!(put(0, ChunkVer(1), b"zero"));
        assert!(!put(0, ChunkVer(2), b"twice"));
        assert!(!put(1, ChunkVer(3), b"stale"));
        assert!(!put(2, ChunkVer(2), b"pending"));
        assert!(!put(3, ChunkVer(1), b"busy"));
        assert!(!put(4, ChunkVer(1), &[0; (16 << 10) + 1]));
        assert!(put(4, ChunkVer(1), b"four"));
        let changes: &[(u32, &[u8])] = &[(0, b"c")];
        assert!(!batch.write_patch(&keys[5], &patch(b"other", b"cther", changes), false));
        assert!(batch.write_patch(&keys[5], &patch(b"old", b"cld", changes), false));
        assert_eq!(batch.publish().unwrap().len(), 3);
        drop(batch);
        drop(busy);
        for (n, bytes) in [(0, "zero"), (1, "newer"), (4, "four"), (5, "cld")] {
            assert_eq!(db.get(&keys[n]).unwrap().read().unwrap(), bytes.as_bytes());
        }
        assert!(db.get(&keys[3]).is_err());
        // Nothing holds on to a key or a slot.
        db.put(key(0), ChunkVer(2), b"again").unwrap();
        db.put(key(3), ChunkVer(1), b"free").unwrap();
        assert_eq!(db.used_slots(), 7);
    }

    #[test]
    fn a_batch_that_is_dropped_changes_nothing() {
        let (_dir, db) = open("drop");
        let keys = [key(1), key(2)];
        let ahead = db.prepare(key(1), ChunkVer(1), b"ahead").unwrap();
        let mut batch = db.batch();
        assert!(batch.write_prepared(&keys[0], ahead, false).is_none());
        assert!(batch.write(&keys[1], ChunkVer(1), b"two", true, false));
        batch.sync().unwrap();
        drop(batch);
        assert_eq!(db.used_slots(), 0);
        assert!(db.get(&keys[0]).is_err() && db.pending(&keys[1]).is_none());
        db.put(key(1), ChunkVer(1), b"one").unwrap();
    }

    #[test]
    fn prepared_data_comes_back_if_its_key_is_busy() {
        let (_dir, db) = open("prepared");
        let keys = [key(1)];
        let mut batch = db.batch();
        assert!(batch.prepare(&keys[0], ChunkVer(1), b"ahead"));
        let ahead = batch.sync().unwrap().remove(0);
        let busy = db.keys.lock(&keys[0]);
        let ahead = batch.write_prepared(&keys[0], ahead, true).unwrap();
        drop(busy);
        assert!(batch.write_prepared(&keys[0], ahead, true).is_none());
        batch.publish().unwrap();
        drop(batch);
        let staged = db.pending(&keys[0]).unwrap();
        assert_eq!(staged.read().unwrap(), b"ahead");
    }

    /// The single write makes room and waits for it if it must.
    #[test]
    fn a_batch_refuses_what_has_no_free_slot() {
        let (_dir, db) = open("full");
        let large = vec![1; 16 << 10];
        let mut n = 0;
        while db.put(key(n), ChunkVer(1), &large).is_ok() {
            n += 1;
        }
        let keys = [key(n), key(0)];
        let mut batch = db.batch();
        assert!(!batch.write(&keys[0], ChunkVer(1), &large, false, false));
        assert!(!batch.prepare(&keys[0], ChunkVer(1), &large));
        // A removal may use the reserve.
        assert!(batch.write(&keys[1], ChunkVer(2), b"gone", false, true));
        batch.publish().unwrap();
    }

    #[test]
    fn a_commit_that_would_wait_is_left_to_the_caller() {
        let (dir, db) = open("commit");
        let limit = MAX_DEFERRED as u32;
        for n in 0..=limit {
            db.stage(key(n), ChunkVer(1), b"new").unwrap();
        }
        let id = key(0);
        assert!(db.try_commit_deferred(&id, ChunkVer(2)).is_none());
        let busy = db.keys.lock(&id);
        assert!(db.try_commit_deferred(&id, ChunkVer(1)).is_none());
        drop(busy);
        for n in 0..limit {
            assert!(db.try_commit_deferred(&key(n), ChunkVer(1)).is_some());
        }
        assert_eq!(db.get(&id).unwrap().read().unwrap(), b"new");
        // One more has to write the log.
        let last = key(limit);
        assert!(db.try_commit_deferred(&last, ChunkVer(1)).is_none());
        db.commit_deferred(&last, ChunkVer(1)).unwrap();
        assert_eq!(db.deferred_commits(), 0);
        let error = db.commit_deferred(&last, ChunkVer(1)).unwrap_err();
        assert_eq!(error.code(), StatusCode::NotFound);
        // What was staged before a restart has to be read first.
        db.stage(last.clone(), ChunkVer(2), b"next").unwrap();
        drop(db);
        let db = ChunkEngine::open_with_config(&dir.0, CONFIG).unwrap();
        assert!(db.try_commit_deferred(&last, ChunkVer(2)).is_none());
        db.commit_deferred(&last, ChunkVer(2)).unwrap();
    }
}
