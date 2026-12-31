//! Rewrites the metadata log so that it holds live entries only.
//!
//! The new log is an ordinary log under a temporary name. It begins with every
//! live entry, captured in pages of the index so that no lock is held for
//! long. Each page notes the log offset it reflects. Records after a page's
//! offset that concern keys of that page are then copied from the old log,
//! first while writers append to it and finally with appends paused. Every
//! record concerns one key, so each key ends with its exact history. A page
//! describes what the log says. A commit that is not in the log yet still
//! appears there as pending, and its record follows like any other.
//!
//! The new log is synced, renamed over the old one, and the directory is
//! synced before any append can be acknowledged. A crash leaves one complete
//! log under the real name, and either one describes the same state.

use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{self, BufReader, ErrorKind, Read, Write};
use std::ops::Bound;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use threefs_core::{ChunkId, Result, StatusCode, ThreeFsError};

use crate::wal::{self, COMPACTED_HEADER, Record, Wal};
use crate::{EngineConfig, Index, corrupt};

pub(crate) const LOG: &str = "metadata.wal";
pub(crate) const NEXT_LOG: &str = "metadata.wal.next";

/// Obsolete bytes to tolerate even when few entries are live.
const SLACK: u64 = 4 << 20;
const PAGE_ENTRIES: usize = if cfg!(test) { 16 } else { 1024 };
const PAGE_BYTES: usize = 64 << 10;
/// Sync the new log this often, so that no single sync delays the writers'.
const SYNC_BYTES: u64 = 1 << 20;
/// Pause appends once at most this much of the old log is left to copy.
const FINAL_BYTES: u64 = 64 << 10;

/// Size and upkeep of the metadata log.
#[derive(Clone, Debug)]
pub struct LogStats {
    pub bytes: u64,
    /// Bytes that a log of only the live entries would need, without a header.
    pub live_bytes: u64,
    /// Times that this engine has replaced the log since it was opened.
    pub rewrites: u64,
    /// Why the most recent automatic rewrite failed, until one succeeds. The
    /// old log stays valid. The next attempt waits for the log to grow.
    pub last_error: Option<ThreeFsError>,
}

#[derive(Default)]
struct Upkeep {
    rewrites: u64,
    last_error: Option<ThreeFsError>,
}

/// The log and the index that it describes. Lock `writer` before `index`.
/// While both are free, `index` reflects the log up to `index.applied`
/// and the commits in `index.deferred`.
pub(crate) struct Metadata {
    root: PathBuf,
    config: EngineConfig,
    pub(crate) index: RwLock<Index>,
    pub(crate) writer: Mutex<Wal>,
    // Set before any slot of a failed batch could be released.
    pub(crate) failed: AtomicBool,
    /// Tells a background rewrite to give up because the engine is closing.
    pub(crate) stop: AtomicBool,
    rewriting: Mutex<()>,
    // No automatic rewrite until the log is this long.
    retry_at: AtomicU64,
    pub(crate) slack: AtomicU64,
    upkeep: Mutex<Upkeep>,
    directory: File,
}

impl Metadata {
    pub(crate) fn new(root: &Path, config: EngineConfig, index: Index, wal: Wal) -> Result<Self> {
        Ok(Self {
            root: root.to_path_buf(),
            config,
            index: RwLock::new(index),
            writer: Mutex::new(wal),
            failed: AtomicBool::new(false),
            stop: AtomicBool::new(false),
            rewriting: Mutex::default(),
            retry_at: AtomicU64::new(0),
            slack: AtomicU64::new(SLACK),
            upkeep: Mutex::default(),
            directory: File::open(root)?,
        })
    }

    /// Drop a rewrite that a crash interrupted. The real log never needs it.
    pub(crate) fn discard_unfinished(root: &Path) -> Result<()> {
        match fs::remove_file(root.join(NEXT_LOG)) {
            Err(error) if error.kind() != ErrorKind::NotFound => Err(error.into()),
            _ => Ok(()),
        }
    }

    pub(crate) fn ensure_healthy(&self) -> Result<()> {
        if self.failed.load(Ordering::Acquire) {
            return Err(ThreeFsError::new(
                StatusCode::Unavailable,
                "chunk engine requires reopen after failed sync",
            ));
        }
        Ok(())
    }

    /// Whether at least half of the log is obsolete. The rewrite then costs
    /// no more than the appends since the last one. The log stays below twice
    /// its live size plus the slack and whatever arrives during a rewrite.
    pub(crate) fn due(&self, index: &Index) -> bool {
        let obsolete = index.applied.saturating_sub(index.live_bytes);
        obsolete >= self.slack.load(Ordering::Relaxed).max(index.live_bytes)
            && index.applied >= self.retry_at.load(Ordering::Relaxed)
    }

    pub(crate) fn stats(&self) -> LogStats {
        let (bytes, live_bytes) = {
            let index = self.index.read().unwrap();
            (index.applied, index.live_bytes)
        };
        let upkeep = self.upkeep.lock().unwrap();
        LogStats {
            bytes,
            live_bytes,
            rewrites: upkeep.rewrites,
            last_error: upkeep.last_error.clone(),
        }
    }

    /// Record a failed attempt and let the log grow before the next one.
    pub(crate) fn postpone(&self, error: ThreeFsError) {
        let index = self.index.read().unwrap();
        let wait = self.slack.load(Ordering::Relaxed).max(index.live_bytes);
        self.retry_at.store(index.applied + wait, Ordering::Relaxed);
        self.upkeep.lock().unwrap().last_error = Some(error);
    }

    pub(crate) fn rewrite_if_due(&self) {
        let exclusive = self.rewriting.lock().unwrap();
        // An explicit rewrite may have finished in the meantime.
        let due = self.due(&self.index.read().unwrap());
        if due && let Err(error) = self.rewrite_exclusively() {
            self.postpone(error);
        }
        drop(exclusive);
    }

    pub(crate) fn rewrite(&self) -> Result<()> {
        let _exclusive = self.rewriting.lock().unwrap();
        self.rewrite_exclusively()
    }

    fn rewrite_exclusively(&self) -> Result<()> {
        self.ensure_healthy()?;
        let path = self.root.join(NEXT_LOG);
        let result = NextLog::create(&path).and_then(|next| self.fill_and_swap(next));
        if result.is_err() {
            // Best effort. The next rewrite or open removes it otherwise.
            let _ = fs::remove_file(&path);
            return result;
        }
        self.retry_at.store(0, Ordering::Relaxed);
        let mut upkeep = self.upkeep.lock().unwrap();
        upkeep.rewrites += 1;
        upkeep.last_error = None;
        Ok(())
    }

    fn fill_and_swap(&self, mut next: NextLog) -> Result<()> {
        // Declared before the lock guard below. Closing the last handle to a
        // large unlinked file takes a while and must not delay appends.
        let old = self
            .writer
            .lock()
            .expect("chunk writer poisoned")
            .file
            .clone();
        let pages = self.capture(&mut next)?;
        let tail = Tail { log: &old, pages };
        let mut copied = tail.pages[0].offset;
        let mut left = u64::MAX;
        loop {
            let end = self.index.read().unwrap().applied;
            // Stop if writers append faster than this copies.
            if end - copied <= FINAL_BYTES || end - copied > left / 2 {
                break;
            }
            left = end - copied;
            tail.copy(copied..end, &mut next, &self.stop)?;
            copied = end;
        }
        // Leave little for the sync that writers wait for.
        next.sync()?;

        let mut wal = self.writer.lock().expect("chunk writer poisoned");
        self.ensure_healthy()?;
        wal.ensure_healthy()?;
        tail.copy(copied..wal.offset, &mut next, &self.stop)?;
        next.finish(self.config, wal.reserves)?;
        #[cfg(test)]
        crate::crash_tests::cut("rewrite_synced");
        // From here on, an error leaves it unknown which log a crash would
        // keep. Neither may accept appends until the directory is read again.
        wal.poisoned = true;
        self.swap(&wal, &next).inspect_err(|_| {
            self.failed.store(true, Ordering::Release);
        })?;
        wal.file = Arc::new(next.file);
        wal.offset = next.len;
        wal.reserved = next.reserved;
        wal.poisoned = false;
        self.index.write().unwrap().applied = wal.offset;
        Ok(())
    }

    #[cfg_attr(not(test), allow(unused_variables, reason = "traced by tests"))]
    fn swap(&self, wal: &Wal, next: &NextLog) -> Result<()> {
        #[cfg(test)]
        let begin = wal
            .trace
            .as_ref()
            .map(|t| t.swap_begin(&self.root.join(LOG)));
        fs::rename(self.root.join(NEXT_LOG), self.root.join(LOG))?;
        #[cfg(test)]
        if let (Some(trace), Some(begin)) = (&wal.trace, begin) {
            trace.swap_end(begin, next.len, next.synced, next.reserved);
        }
        #[cfg(test)]
        crate::crash_tests::cut("rewrite_renamed");
        #[cfg(test)]
        let begin = wal.trace.as_ref().map(|t| t.tick());
        #[cfg(test)]
        if wal.fail_sync {
            return Err(io::Error::other("injected directory sync failure").into());
        }
        self.directory.sync_all()?;
        #[cfg(test)]
        if let (Some(trace), Some(begin)) = (&wal.trace, begin) {
            trace.push(begin, crate::power_tests::Op::DirSync);
        }
        #[cfg(test)]
        crate::crash_tests::cut("rewrite_durable");
        Ok(())
    }

    /// Write every live entry, one short index read at a time.
    fn capture(&self, next: &mut NextLog) -> Result<Vec<Page>> {
        let mut pages: Vec<Page> = Vec::new();
        loop {
            check(&self.stop)?;
            let after = pages.last().and_then(|p| p.last.as_ref());
            let page = {
                let index = self.index.read().unwrap();
                let last = next.push_page(&index, after)?;
                Page {
                    last,
                    offset: index.applied,
                }
            };
            next.write()?;
            #[cfg(test)]
            crate::crash_tests::cut("rewrite_partial");
            let done = page.last.is_none();
            pages.push(page);
            if done {
                return Ok(pages);
            }
        }
    }
}

fn check(stop: &AtomicBool) -> Result<()> {
    if stop.load(Ordering::Acquire) {
        return Err(ThreeFsError::new(
            StatusCode::Unavailable,
            "chunk engine is closing",
        ));
    }
    Ok(())
}

/// Every key after the previous page, up to and including `last`, as of
/// `offset` in the old log. No `last` means no upper bound.
struct Page {
    last: Option<ChunkId>,
    offset: u64,
}

struct Tail<'a> {
    log: &'a File,
    pages: Vec<Page>,
}

impl Tail<'_> {
    /// Copy the records in `range` that their key's page does not reflect.
    fn copy(
        &self,
        range: std::ops::Range<u64>,
        next: &mut NextLog,
        stop: &AtomicBool,
    ) -> Result<()> {
        let mut offset = range.start;
        let mut input = BufReader::with_capacity(PAGE_BYTES, ReadAt(self.log, offset));
        while offset < range.end {
            let (record, size) = Record::read(&mut input, offset, range.end - offset)?
                .ok_or_else(|| corrupt("metadata WAL is shorter than its applied records"))?;
            let id = record.id();
            let page = self
                .pages
                .partition_point(|p| p.last.as_ref().is_some_and(|last| last < id));
            if offset >= self.pages[page].offset {
                next.push(&record)?;
                if next.buffer.len() >= PAGE_BYTES {
                    check(stop)?;
                    next.write()?;
                }
            }
            offset += size;
        }
        next.write()
    }
}

/// Reads without moving the position that appends use.
struct ReadAt<'a>(&'a File, u64);

impl Read for ReadAt<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let n = self.0.read_at(buffer, self.1)?;
        self.1 += n as u64;
        Ok(n)
    }
}

struct NextLog {
    file: File,
    len: u64,
    synced: u64,
    // Length including the zeros after the last record.
    reserved: u64,
    buffer: Vec<u8>,
}

impl NextLog {
    fn create(path: &Path) -> Result<Self> {
        let mut file = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)?;
        // The final header replaces these zeros once the length is known.
        file.write_all(&[0; COMPACTED_HEADER])?;
        Ok(Self {
            file,
            len: COMPACTED_HEADER as u64,
            synced: 0,
            reserved: 0,
            buffer: Vec::new(),
        })
    }

    fn end(&self) -> u64 {
        self.len + self.buffer.len() as u64
    }

    fn push(&mut self, record: &Record) -> Result<()> {
        record.encode(self.end(), &mut self.buffer)
    }

    /// Append the entries of the keys after `after`. Return the last key, or
    /// none once the index is exhausted.
    fn push_page(&mut self, index: &Index, after: Option<&ChunkId>) -> Result<Option<ChunkId>> {
        let from = (
            after.map_or(Bound::Unbounded, Bound::Excluded),
            Bound::Unbounded,
        );
        let mut committed = index.committed.range::<ChunkId, _>(from).peekable();
        let mut pending = index.pending.range::<ChunkId, _>(from).peekable();
        let unlogged: HashMap<_, _> = (index.deferred.iter())
            .map(|commit| (&commit.id, &commit.previous))
            .collect();
        let mut last = None;
        for _ in 0..PAGE_ENTRIES {
            let id = match (committed.peek(), pending.peek()) {
                (Some((a, _)), Some((b, _))) => (*a).min(*b),
                (Some((id, _)), None) | (None, Some((id, _))) => *id,
                (None, None) => return Ok(None),
            };
            if self.buffer.len() >= PAGE_BYTES {
                break;
            }
            // A pending version follows the committed one that it replaces.
            if let Some(previous) = unlogged.get(id) {
                let (_, chunk) = committed.next().expect("deferred commit");
                if let Some(previous) = previous {
                    wal::encode_entry(&previous.meta, false, self.end(), &mut self.buffer)?;
                }
                wal::encode_entry(&chunk.meta, true, self.end(), &mut self.buffer)?;
                last = Some(id.clone());
                continue;
            }
            for (entries, staged) in [(&mut committed, false), (&mut pending, true)] {
                if let Some((_, chunk)) = entries.next_if(|(key, _)| *key == id) {
                    wal::encode_entry(&chunk.meta, staged, self.end(), &mut self.buffer)?;
                }
            }
            last = Some(id.clone());
        }
        Ok(last)
    }

    fn write(&mut self) -> Result<()> {
        self.file.write_all(&self.buffer)?;
        self.len = self.end();
        self.buffer.clear();
        if self.len - self.synced >= SYNC_BYTES {
            self.sync()?;
        }
        Ok(())
    }

    fn sync(&mut self) -> Result<()> {
        self.file.sync_data()?;
        self.synced = self.len;
        Ok(())
    }

    /// Seal everything written so far as durable content.
    fn finish(&mut self, config: EngineConfig, reserve: bool) -> Result<()> {
        let header = wal::compacted_header(config, self.len);
        self.file.write_all_at(&header, 0)?;
        self.reserved = if reserve {
            wal::write_zeros(&self.file, self.len)?
        } else {
            self.len
        };
        self.sync()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ChunkEngine, ChunkMeta, EngineConfig};
    use std::sync::atomic::AtomicUsize;
    use std::thread;
    use threefs_core::ChunkVer;

    const CONFIG: EngineConfig = EngineConfig {
        max_chunk: 16 << 10,
        regions: 5,
    };

    struct Dir(PathBuf);

    impl Dir {
        fn new() -> Self {
            static SERIAL: AtomicUsize = AtomicUsize::new(0);
            let serial = SERIAL.fetch_add(1, Ordering::Relaxed);
            let dir =
                std::env::temp_dir().join(format!("3fsrs-rewrite-{}-{serial}", std::process::id()));
            fs::create_dir(&dir).unwrap();
            Self(dir)
        }

        fn open(&self) -> Result<ChunkEngine> {
            ChunkEngine::open_with_config(&self.0, CONFIG)
        }

        fn log(&self) -> PathBuf {
            self.0.join(LOG)
        }
    }

    impl Drop for Dir {
        fn drop(&mut self) {
            fs::remove_dir_all(&self.0).unwrap();
        }
    }

    fn id(n: usize) -> ChunkId {
        ChunkId::new((n as u32).to_be_bytes())
    }

    /// Bytes for slots of three classes.
    fn data(n: usize, version: ChunkVer) -> Vec<u8> {
        let len = [16, 5000, 9000][(n + version.get() as usize) % 3];
        vec![n as u8; len]
    }

    fn state(db: &ChunkEngine) -> Vec<(ChunkMeta, bool)> {
        let index = db.metadata.index.read().unwrap();
        let live = |chunks: &std::collections::BTreeMap<_, Arc<crate::Chunk>>, pending| {
            chunks
                .values()
                .map(|c| (c.meta.clone(), pending))
                .collect::<Vec<_>>()
        };
        [live(&index.committed, false), live(&index.pending, true)].concat()
    }

    /// Committed, pending and doubly present keys across several pages.
    fn populate(db: &ChunkEngine) {
        for n in 0..100 {
            if n % 3 != 1 {
                db.put(id(n), ChunkVer(1), &[n as u8; 9]).unwrap();
            }
            if n % 3 != 0 {
                db.stage(id(n), ChunkVer(2), &[n as u8; 7]).unwrap();
            }
        }
    }

    #[test]
    fn a_rewrite_keeps_exactly_the_live_entries() {
        let dir = Dir::new();
        let db = dir.open().unwrap();
        // An empty log must survive a rewrite too.
        db.compact_log().unwrap();
        populate(&db);
        for n in (0..100).step_by(6) {
            db.remove(&id(n)).unwrap();
        }
        let before = state(&db);
        let stats = db.compact_log().unwrap();
        assert_eq!(stats.bytes, COMPACTED_HEADER as u64 + stats.live_bytes);
        assert_eq!(stats.rewrites, 2);
        assert_eq!(fs::metadata(dir.log()).unwrap().len(), stats.bytes);
        assert_eq!(state(&db), before);
        db.put(id(500), ChunkVer(1), b"after").unwrap();
        let before = state(&db);
        drop(db);
        let db = dir.open().unwrap();
        assert_eq!(state(&db), before);
        // The recovered accounting matches what the running engine kept.
        assert_eq!(
            db.log_stats().live_bytes,
            db.compact_log().unwrap().bytes - COMPACTED_HEADER as u64
        );
    }

    #[test]
    fn writers_reusing_every_free_slot_lose_nothing_to_concurrent_rewrites() {
        const WRITERS: usize = 6;
        let dir = Dir::new();
        for round in 0..4 {
            let db = dir.open().unwrap();
            let done = AtomicUsize::new(0);
            let mut during = 0;
            thread::scope(|scope| {
                for part in 0..WRITERS {
                    let (db, done) = (&db, &done);
                    scope.spawn(move || {
                        for step in 0..600 {
                            // Freed slots move between distant keys at once,
                            // and now and then between classes.
                            let n = (step * 7 % 40) * WRITERS + part;
                            let old = db.get(&id(n)).ok().map_or(0, |c| c.meta().version.get());
                            let next = ChunkVer(old + 1);
                            let data = data(n, next);
                            match step % 5 {
                                0 if old != 0 => db.remove(&id(n)).unwrap(),
                                1 | 2 => {
                                    db.stage(id(n), next, &data).unwrap();
                                    match step % 5 {
                                        1 => db.commit(&id(n), next),
                                        _ => db.commit_deferred(&id(n), next),
                                    }
                                    .unwrap();
                                }
                                3 => {
                                    db.stage(id(n), next, &data).unwrap();
                                    db.discard(&id(n), next).unwrap();
                                }
                                _ => {
                                    db.put(id(n), next, &data).unwrap();
                                }
                            }
                        }
                        done.fetch_add(1, Ordering::SeqCst);
                    });
                }
                while done.load(Ordering::SeqCst) < WRITERS {
                    db.compact_log().unwrap();
                    if during % 4 == 0 {
                        db.compact_once().unwrap();
                    }
                    during += 1;
                }
            });
            assert!(during > 3, "round {round} had {during} rewrites");
            let before = state(&db);
            drop(db);
            let db = dir.open().unwrap();
            assert_eq!(state(&db), before, "round {round}");
            for (meta, _) in before {
                let n = u32::from_be_bytes(meta.id.as_bytes().try_into().unwrap());
                let data = data(n as usize, meta.version);
                assert_eq!(db.get(&meta.id).unwrap().read().unwrap(), data);
            }
        }
    }

    #[test]
    fn the_log_stays_bounded_without_help() {
        let dir = Dir::new();
        let db = dir.open().unwrap();
        db.metadata.slack.store(2048, Ordering::Relaxed);
        populate(&db);
        let mut longest = 0;
        for version in 10..3000 {
            db.put(id(200), ChunkVer(version), b"again").unwrap();
            longest = longest.max(db.log_stats().bytes);
        }
        let stats = db.log_stats();
        assert!(stats.rewrites > 5, "{stats:?}");
        assert!(stats.last_error.is_none(), "{stats:?}");
        // Everything appended would be about 120 KB.
        assert!(longest < 60_000, "log reached {longest} bytes");
        let before = state(&db);
        // Close while a rewrite may be running, then reopen at once.
        drop(db);
        assert_eq!(state(&dir.open().unwrap()), before);
    }

    #[test]
    fn growth_without_obsolete_records_never_triggers_a_rewrite() {
        let dir = Dir::new();
        let db = dir.open().unwrap();
        db.metadata.slack.store(64, Ordering::Relaxed);
        for n in 0..200 {
            db.put(id(n), ChunkVer(1), b"new").unwrap();
        }
        drop(db.rewriter.lock().unwrap().take().map(|r| r.join()));
        assert_eq!(db.log_stats().rewrites, 0);
    }

    #[test]
    fn a_failed_rewrite_is_reported_and_leaves_the_engine_writable() {
        let dir = Dir::new();
        let db = dir.open().unwrap();
        db.metadata.slack.store(1024, Ordering::Relaxed);
        // A directory in the way stands in for a full or failing disk.
        fs::create_dir(dir.0.join(NEXT_LOG)).unwrap();
        let mut version = 0;
        let mut overwrite = |count| {
            for _ in 0..count {
                version += 1;
                db.put(id(0), ChunkVer(version), b"value").unwrap();
            }
            drop(db.rewriter.lock().unwrap().take().map(|r| r.join()));
        };
        overwrite(60);
        let stats = db.log_stats();
        assert!(stats.last_error.is_some() && stats.rewrites == 0);
        assert!(db.compact_log().is_err());
        fs::remove_dir(dir.0.join(NEXT_LOG)).unwrap();
        overwrite(60);
        let stats = db.log_stats();
        assert!(
            stats.last_error.is_none() && stats.rewrites > 0,
            "{stats:?}"
        );
        let before = state(&db);
        drop(db);
        assert_eq!(state(&dir.open().unwrap()), before);
    }

    #[test]
    fn an_uncertain_rename_stops_the_engine_until_reopen() {
        let dir = Dir::new();
        let db = dir.open().unwrap();
        populate(&db);
        let before = state(&db);
        db.metadata.writer.lock().unwrap().fail_next_sync();
        db.compact_log().unwrap_err();
        for error in [
            db.put(id(300), ChunkVer(1), b"x").unwrap_err(),
            db.compact_log().unwrap_err(),
        ] {
            assert_eq!(error.code(), StatusCode::Unavailable);
        }
        drop(db);
        assert_eq!(state(&dir.open().unwrap()), before);
    }

    #[test]
    fn damage_to_the_durable_part_is_never_taken_for_a_torn_append() {
        let dir = Dir::new();
        let db = dir.open().unwrap();
        for n in 0..5 {
            db.put(id(n), ChunkVer(1), b"value").unwrap();
        }
        let durable = db.compact_log().unwrap().bytes as usize;
        let before = state(&db);
        db.put(id(9), ChunkVer(1), b"tail").unwrap();
        drop(db);
        let bytes = fs::read(dir.log()).unwrap();
        let rejected = |bytes: &[u8]| {
            fs::write(dir.log(), bytes).unwrap();
            assert_eq!(dir.open().unwrap_err().code(), StatusCode::ChecksumMismatch);
            assert_eq!(fs::read(dir.log()).unwrap(), bytes);
        };
        for cut in 0..durable {
            rejected(&bytes[..cut]);
            let mut zeroed = bytes.clone();
            zeroed[cut..].fill(0);
            // The last durable byte may itself be zero.
            if zeroed[..durable] != bytes[..durable] {
                rejected(&zeroed);
            }
        }
        for at in 0..bytes.len() {
            let mut flipped = bytes.clone();
            flipped[at] ^= 0x80;
            rejected(&flipped);
        }
        for cut in durable..bytes.len() {
            fs::write(dir.log(), &bytes[..cut]).unwrap();
            assert_eq!(state(&dir.open().unwrap()), before);
            assert_eq!(fs::read(dir.log()).unwrap(), bytes[..durable]);
        }
    }
}
