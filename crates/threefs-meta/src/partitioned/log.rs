//! The durable log. One thread writes and syncs batches of commit records.
//!
//! A segment file is a sequence of batches, each starting at a multiple of
//! 4 KiB. All integers are little endian.
//!
//! | Offset | Bytes | Field |
//! |------:|------:|-------|
//! | 0 | 8 | Magic and format version |
//! | 8 | 8 | Random identity of the store |
//! | 16 | 8 | Offset of this batch in the file |
//! | 24 | 8 | Epoch of the primary that wrote it, zero without replication |
//! | 32 | 8 | Sequence number of the first record |
//! | 40 | 4 | Number of records |
//! | 44 | 4 | Body length |
//! | 48 | 4 | CRC32C of the body |
//! | 52 | 4 | CRC32C of the 52 bytes before |
//!
//! A record is a u32 length and a list of operations, each with a tag, a u16
//! key length, a u32 value length, the key and the value.
//!
//! **Recovery.** A batch is written only after the one before it was synced,
//! so a power cut can damage only the last one. None of its records were
//! acknowledged. A damaged batch with a valid one anywhere behind it means
//! lost data, and the store refuses to open. A segment is complete when its
//! successor exists. Damage to the final batch of the final segment after its
//! sync cannot be told from a torn write. Ruling that out needs a second copy.

use std::collections::{BTreeMap, VecDeque};
use std::fs::{self, File};
use std::io;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::{Buf, Bytes};
use threefs_core::{NodeId, Result, StatusCode, ThreeFsError, crc32c};
use tokio::sync::{oneshot, watch};

use super::levels::{Archive, Levels};
use super::tables::View;
use super::{Key, Tables, Write, checkpoint};

const MAGIC: &[u8; 8] = b"3FMLOG\0\x02";
const HEADER: usize = 56;
const BLOCK: usize = 4096;
/// Tag and lengths of one operation.
pub(super) const OPERATION: usize = 7;
const MAX_BODY: usize = 1 << 30;
/// Most bytes in one batch, unless its only record is larger. Batches travel to
/// other replicas in one message.
const BATCH: usize = 2 << 20;
/// Batches kept in memory for replicas that follow closely.
const RECENT: usize = 64 << 20;

/// How long a commit waits for other replicas.
const PATIENCE: Duration = Duration::from_secs(10);

const SET: u8 = 1;
const CLEAR: u8 = 2;
const MAX: u8 = 3;

#[derive(Debug, Clone, Copy)]
pub struct LogOptions {
    /// Snapshot the store once this many bytes were logged since the last
    /// snapshot. The open has to replay about as much.
    pub checkpoint_bytes: u64,
    /// Zero-fill the log this far ahead. Later syncs then do not have to
    /// journal a change of the file's size or extents.
    pub preallocate_bytes: u64,
    /// How much data to keep in memory. What was changed since the last
    /// snapshot, and 1% to 2% of everything else, come on top.
    pub memory_bytes: u64,
}

/// Half of the machine's memory, or 4 GiB if that is unknown.
fn default_memory() -> u64 {
    let info = fs::read_to_string("/proc/meminfo").unwrap_or_default();
    let total = info.lines().find_map(|line| {
        let size = line.strip_prefix("MemTotal:")?.trim().strip_suffix("kB")?;
        size.trim().parse::<u64>().ok()
    });
    total.map_or(4 << 30, |kilobytes| kilobytes << 9)
}

impl Default for LogOptions {
    fn default() -> Self {
        Self {
            checkpoint_bytes: 256 << 20,
            preallocate_bytes: 8 << 20,
            memory_bytes: default_memory(),
        }
    }
}

pub(super) fn corrupt(path: &Path, offset: u64) -> ThreeFsError {
    ThreeFsError::new(
        StatusCode::ChecksumMismatch,
        format!(
            "metadata store is damaged: {} at byte {offset}",
            path.display()
        ),
    )
}

fn failed() -> ThreeFsError {
    ThreeFsError::new(
        StatusCode::Unavailable,
        "metadata log failed, reopen the store to recover",
    )
}

pub(super) fn encode(writes: &BTreeMap<Key, Write>, size: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + size);
    out.extend_from_slice(&[0; 4]);
    for (key, write) in writes {
        let (tag, value): (u8, &[u8]) = match write {
            Write::Set(value) => (SET, value),
            Write::Clear => (CLEAR, &[]),
            Write::Max(value) => (MAX, value),
        };
        out.push(tag);
        out.extend_from_slice(&(key.len() as u16).to_le_bytes());
        out.extend_from_slice(&(value.len() as u32).to_le_bytes());
        out.extend_from_slice(key);
        out.extend_from_slice(value);
    }
    let len = (out.len() - 4) as u32;
    out[..4].copy_from_slice(&len.to_le_bytes());
    out
}

/// Decode one record body. `None` if it is malformed.
fn decode(mut body: Bytes) -> Option<Vec<(Key, Write)>> {
    let mut writes = Vec::new();
    while !body.is_empty() {
        let tag = body.try_get_u8().ok()?;
        let key = body.try_get_u16_le().ok()? as usize;
        let value = body.try_get_u32_le().ok()? as usize;
        if body.len() < key + value {
            return None;
        }
        let key = Key::from(&*body.split_to(key));
        // Do not keep the whole log buffer alive for one value.
        let value = Bytes::copy_from_slice(&body.split_to(value));
        let write = match tag {
            SET => Write::Set(value),
            CLEAR => Write::Clear,
            MAX => Write::Max(value),
            _ => return None,
        };
        writes.push((key, write));
    }
    Some(writes)
}

struct Header {
    epoch: u64,
    first: u64,
    records: u32,
    body: usize,
    crc: u32,
}

impl Header {
    fn encode(&self, store: u64, offset: u64) -> [u8; HEADER] {
        let mut out = [0; HEADER];
        out[..8].copy_from_slice(MAGIC);
        out[8..16].copy_from_slice(&store.to_le_bytes());
        out[16..24].copy_from_slice(&offset.to_le_bytes());
        out[24..32].copy_from_slice(&self.epoch.to_le_bytes());
        out[32..40].copy_from_slice(&self.first.to_le_bytes());
        out[40..44].copy_from_slice(&self.records.to_le_bytes());
        out[44..48].copy_from_slice(&(self.body as u32).to_le_bytes());
        out[48..52].copy_from_slice(&self.crc.to_le_bytes());
        let crc = crc32c(&out[..52]);
        out[52..].copy_from_slice(&crc.to_le_bytes());
        out
    }

    /// `None` unless this is an intact header of this store at this offset.
    fn decode(bytes: &[u8; HEADER], store: u64, offset: u64) -> Option<Self> {
        let u64_at = |at: usize| u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap());
        let u32_at = |at: usize| u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap());
        let good = u32_at(52) == crc32c(&bytes[..52])
            && bytes[..8] == *MAGIC
            && u64_at(8) == store
            && u64_at(16) == offset;
        good.then(|| Self {
            epoch: u64_at(24),
            first: u64_at(32),
            records: u32_at(40),
            body: u32_at(44) as usize,
            crc: u32_at(48),
        })
    }
}

pub(super) fn segment_path(root: &Path, first: u64) -> PathBuf {
    root.join(format!("log.{first:020}"))
}

pub(super) fn sync_directory(root: &Path) -> io::Result<()> {
    File::open(root)?.sync_all()
}

/// Files called `prefix.NUMBER` in ascending order.
pub(super) fn numbered(root: &Path, prefix: &str) -> Result<Vec<(u64, PathBuf)>> {
    let mut found = Vec::new();
    for entry in fs::read_dir(root)? {
        let path = entry?.path();
        let number = path
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| name.strip_prefix(prefix)?.strip_prefix('.'))
            .and_then(|number| number.parse().ok());
        if let Some(number) = number {
            found.push((number, path));
        }
    }
    found.sort_unstable();
    Ok(found)
}

/// Load or create the identity that ties log batches to this store. All
/// replicas of a store have the same one.
fn identity(root: &Path, group: Option<u64>) -> Result<u64> {
    let path = root.join("identity");
    match fs::read(&path) {
        Ok(bytes) => {
            let fields = bytes.first_chunk::<8>().zip(bytes.get(8..12));
            match fields {
                Some((id, crc)) if bytes.len() == 12 && crc == crc32c(id).to_le_bytes() => {
                    let id = u64::from_le_bytes(*id);
                    if group.is_some_and(|group| group != id) {
                        return Err(ThreeFsError::new(
                            StatusCode::InvalidArgument,
                            "the directory belongs to another metadata store",
                        ));
                    }
                    Ok(id)
                }
                _ => Err(corrupt(&path, 0)),
            }
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            if !numbered(root, "log")?.is_empty() || !numbered(root, "checkpoint")?.is_empty() {
                return Err(corrupt(&path, 0));
            }
            // Only has to differ from files that were copied in by accident.
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default();
            let mixed = group.unwrap_or_else(|| {
                now.as_nanos() as u64 ^ u64::from(std::process::id()).rotate_left(40)
            });
            let mut bytes = mixed.to_le_bytes().to_vec();
            bytes.extend_from_slice(&crc32c(&bytes).to_le_bytes());
            let temporary = root.join("identity.new");
            fs::write(&temporary, &bytes)?;
            File::open(&temporary)?.sync_all()?;
            fs::rename(&temporary, &path)?;
            sync_directory(root)?;
            Ok(mixed)
        }
        Err(error) => Err(error.into()),
    }
}

/// Commit records that were written and synced together.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Batch {
    pub(super) epoch: u64,
    pub(super) first: u64,
    pub(super) records: u32,
    pub(super) body: Bytes,
}

impl Batch {
    pub(super) fn last(&self) -> u64 {
        self.first + u64::from(self.records) - 1
    }

    /// The records from `next` on, which this batch must contain. Replicas
    /// group the same records differently.
    fn from(mut self, next: u64) -> Option<Self> {
        while self.first < next {
            let length = self.body.try_get_u32_le().ok()? as usize;
            if length > self.body.len() {
                return None;
            }
            self.body.advance(length);
            self.first += 1;
            self.records -= 1;
        }
        Some(self)
    }
}

/// Which epoch wrote each position. A position and its epoch identify the whole
/// log up to there, because an epoch has one primary, which never writes a
/// position twice.
#[derive(Debug, Clone)]
pub(super) struct Epochs(Vec<(u64, u64)>);

impl Epochs {
    /// Nothing is known about positions before this one.
    pub(super) fn new(position: u64, epoch: u64) -> Self {
        Self(vec![(position, epoch)])
    }

    /// Returns false for an epoch that is lower than the last.
    pub(super) fn extend(&mut self, first: u64, epoch: u64) -> bool {
        // Positions before the snapshot are replayed over, but not recorded.
        let (position, last) = *self.0.last().expect("never empty");
        if first <= position {
            return true;
        }
        if epoch > last {
            self.0.push((first, epoch));
        }
        epoch >= last
    }

    pub(super) fn at(&self, position: u64) -> Option<u64> {
        let found = self.0.iter().rev().find(|(first, _)| *first <= position);
        found.map(|(_, epoch)| *epoch)
    }

    pub(super) fn last(&self) -> u64 {
        self.0.last().expect("never empty").1
    }
}

#[cfg(test)]
type Faults = Arc<Mutex<Option<super::tests::Fault>>>;
#[cfg(not(test))]
type Faults = ();

/// The files of a store, open for appending.
pub(super) struct Journal {
    root: PathBuf,
    pub(super) store: u64,
    preallocate: u64,
    segment: Segment,
    pub(super) last: u64,
    pub(super) epochs: Epochs,
    snapshot: u64,
    /// The snapshot can contain parts of the commits up to here. They are only
    /// complete with this much of the log.
    pub(super) whole: u64,
    lock: Arc<File>,
    fault: Faults,
}

/// A copy that stopped between a snapshot and the log that belongs to it.
pub(super) fn incomplete() -> ThreeFsError {
    ThreeFsError::new(
        StatusCode::Unavailable,
        "this metadata copy is incomplete, and has to get the rest from another one",
    )
}

/// Exists from the first attempt to become primary of a new group until there
/// is something in the log.
const CLAIMED: &str = "claimed";

/// Its presence means that a replacement of all files did not finish.
const REPLACING: &str = "replacing";

pub(super) fn lock(root: &Path) -> Result<Arc<File>> {
    fs::create_dir_all(root)?;
    let lock = File::options()
        .write(true)
        .create(true)
        .truncate(false)
        .open(root.join("lock"))?;
    lock.try_lock().map_err(|_| {
        ThreeFsError::new(StatusCode::Unavailable, "metadata store is already open")
    })?;
    Ok(Arc::new(lock))
}

fn remove_data(root: &Path) -> Result<()> {
    for prefix in ["log", "checkpoint", "run"] {
        for (_, path) in numbered(root, prefix)? {
            fs::remove_file(path)?;
        }
    }
    sync_directory(root)?;
    Ok(())
}

impl Journal {
    /// Load everything into empty tables. `group` is the identity that the
    /// store must have, or gets if it is new.
    pub(super) fn recover(
        root: &Path,
        lock: Arc<File>,
        group: Option<u64>,
        tables: &Tables,
        options: LogOptions,
    ) -> Result<Self> {
        let store = identity(root, group)?;
        if root.join(REPLACING).try_exists()? {
            remove_data(root)?;
            fs::remove_file(root.join(REPLACING))?;
            sync_directory(root)?;
        }
        let _ = fs::remove_file(root.join("snapshot.new"));
        let (levels, snapshot) = Levels::open(root, store)?;
        let levels = Arc::new(levels);
        tables.attach(Arc::clone(&levels))?;
        if let Some(path) = &snapshot.old {
            checkpoint::load(path, store, snapshot.position, |key, entry| {
                tables.restore(key, entry);
            })?;
        }
        let segments = numbered(root, "log")?;
        // Segments up to the snapshot are only left if their removal was
        // interrupted. The snapshot covers them.
        let skip = segments
            .iter()
            .rposition(|(first, _)| *first <= snapshot.position + 1)
            .unwrap_or(0);
        let mut next = snapshot.position + 1;
        let mut epochs = Epochs::new(snapshot.position, snapshot.epoch);
        for (at, (first, path)) in segments.iter().enumerate().skip(skip) {
            if *first > next || (at > skip && *first != next) {
                return Err(corrupt(path, 0));
            }
            let complete = segments.get(at + 1).map(|(first, _)| *first);
            let after = snapshot.position;
            next = replay(path, store, *first, complete, after, tables, &mut epochs)?;
        }
        if segments.is_empty() && snapshot.position > 0 || next <= snapshot.position {
            return Err(corrupt(&segment_path(root, snapshot.position + 1), 0));
        }
        levels.clean()?;
        if next > 1 {
            let _ = fs::remove_file(root.join(CLAIMED));
        }
        let whole = levels.last().max(snapshot.position);
        tables.opened(whole, next - 1);
        Ok(Self {
            root: root.to_owned(),
            store,
            preallocate: options.preallocate_bytes,
            segment: Segment::create(root, next)?,
            last: next - 1,
            epochs,
            snapshot: snapshot.position,
            whole,
            lock,
            fault: Faults::default(),
        })
    }

    /// Replace all data with a complete archive, and recover from that.
    /// An interruption leaves an empty store.
    pub(super) fn replace(
        self,
        file: &Path,
        position: u64,
        tables: &Tables,
        options: LogOptions,
    ) -> Result<Self> {
        let Self {
            root, store, lock, ..
        } = self;
        File::create(root.join(REPLACING))?.sync_all()?;
        sync_directory(&root)?;
        remove_data(&root)?;
        Levels::adopt(&root, store, file, position)?;
        Segment::create(&root, position + 1)?;
        fs::remove_file(root.join(REPLACING))?;
        sync_directory(&root)?;
        Self::recover(&root, lock, Some(store), tables, options)
    }

    /// Shared with threads that must end before the store opens again.
    pub(super) fn lock(&self) -> &Arc<File> {
        &self.lock
    }

    pub(super) fn append(&mut self, batch: &Batch) -> Result<()> {
        debug_assert_eq!(batch.first, self.last + 1);
        self.segment
            .write(self.store, self.preallocate, batch, &self.fault)?;
        self.epochs.extend(batch.first, batch.epoch);
        self.last = batch.last();
        Ok(())
    }

    /// Append a batch from elsewhere and make it visible.
    pub(super) fn accept(&mut self, tables: &Tables, batch: &Batch) -> Result<()> {
        self.append(batch)?;
        apply(tables, batch.first, batch.records, batch.body.clone(), 0)
            .ok_or_else(|| corrupt(&self.root, batch.first))
    }

    pub(super) fn rotate(&mut self) -> Result<()> {
        self.segment = Segment::create(&self.root, self.last + 1)?;
        Ok(())
    }
}

/// Whether an empty store has never had anything, rather than lost it. Call
/// this with `new` before the first change of a group's view.
pub(super) fn is_new(root: &Path, new: bool) -> Result<bool> {
    let path = root.join(CLAIMED);
    if new {
        File::create(&path)?.sync_all()?;
        sync_directory(root)?;
    }
    Ok(path.try_exists()?)
}

const PROPOSED: &str = "proposed";

/// Remember the epoch of a view that names this replica as primary. Call this
/// before the arbiter can get it. An older disk then shows at the next start.
pub(super) fn propose(root: &Path, epoch: u64) -> Result<()> {
    let mut bytes = epoch.to_le_bytes().to_vec();
    bytes.extend_from_slice(&crc32c(&bytes).to_le_bytes());
    let temporary = root.join("proposed.new");
    fs::write(&temporary, &bytes)?;
    File::open(&temporary)?.sync_all()?;
    fs::rename(&temporary, root.join(PROPOSED))?;
    Ok(sync_directory(root)?)
}

/// The last epoch that was remembered, if any was.
pub(super) fn proposed(root: &Path) -> Result<Option<u64>> {
    let path = root.join(PROPOSED);
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let fields = bytes.first_chunk::<8>().zip(bytes.get(8..));
    match fields {
        Some((epoch, crc)) if crc == crc32c(epoch).to_le_bytes() => {
            Ok(Some(u64::from_le_bytes(*epoch)))
        }
        _ => Err(corrupt(&path, 0)),
    }
}

/// Write out what changed, and drop the log through `position`, where a segment
/// ends. `settle` as in [`Tables::snapshot`]. `lock` is for a merge that this
/// can start.
pub(super) fn snapshot(
    root: &Path,
    lock: &Arc<File>,
    tables: &Tables,
    view: View<'_>,
    (position, epoch): (u64, u64),
    settle: impl Fn(bool) -> Result<()>,
) -> Result<()> {
    tables.snapshot(view, position, epoch, settle)?;
    for (first, path) in numbered(root, "log")? {
        if first <= position {
            fs::remove_file(path)?;
        }
    }
    for (old, path) in numbered(root, "checkpoint")? {
        if old < position {
            fs::remove_file(path)?;
        }
    }
    sync_directory(root)?;
    if let Some(levels) = tables.levels() {
        levels.merge_when_due(lock);
    }
    Ok(())
}

/// Reads batches back from the segments, also while they grow.
pub(super) struct Reader {
    root: PathBuf,
    store: u64,
    file: File,
    offset: u64,
    next: u64,
    /// Skip records before this one.
    wanted: u64,
}

impl Reader {
    /// `None` if the log on disk starts later.
    pub(super) fn seek(root: &Path, store: u64, next: u64) -> Result<Option<Self>> {
        let segments = numbered(root, "log")?;
        let Some((first, path)) = segments.into_iter().rfind(|(first, _)| *first <= next) else {
            return Ok(None);
        };
        let mut reader = Self {
            root: root.to_owned(),
            store,
            file: File::open(path)?,
            offset: 0,
            next: first,
            wanted: next,
        };
        loop {
            let before = (reader.offset, reader.next);
            let Some(batch) = reader.here()? else {
                // At the end of what exists, which can be exactly right.
                return Ok((reader.next == next).then_some(reader));
            };
            if batch.last() >= next {
                (reader.offset, reader.next) = before;
                return Ok(Some(reader));
            }
        }
    }

    pub(super) fn next(&self) -> u64 {
        self.next.max(self.wanted)
    }

    /// The next batch, or `None` at the end of what was written so far.
    pub(super) fn read(&mut self) -> Result<Option<Batch>> {
        let wanted = self.wanted;
        let split = |batch: Option<Batch>| batch.and_then(|batch| batch.from(wanted));
        let mut found = split(self.here()?);
        if found.is_none() {
            // An empty segment and its successor would have the same name.
            match File::open(segment_path(&self.root, self.next)) {
                Ok(file) => {
                    (self.file, self.offset) = (file, 0);
                    found = split(self.here()?);
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.into()),
            }
        }
        Ok(found)
    }

    fn here(&mut self) -> Result<Option<Batch>> {
        let len = self.file.metadata()?.len();
        let Some((header, body)) = read_batch(&self.file, self.store, self.offset, len)? else {
            return Ok(None);
        };
        if header.first != self.next || header.records == 0 {
            return Ok(None);
        }
        self.offset += (HEADER + body.len()).next_multiple_of(BLOCK) as u64;
        self.next += u64::from(header.records);
        Ok(Some(Batch {
            epoch: header.epoch,
            first: header.first,
            records: header.records,
            body,
        }))
    }
}

/// Apply the records of one batch, except those up to `after`. `None` if they
/// are malformed.
fn apply(tables: &Tables, first: u64, records: u32, mut body: Bytes, after: u64) -> Option<()> {
    for position in first..first + u64::from(records) {
        let length = body.try_get_u32_le().ok()? as usize;
        if length > body.len() {
            return None;
        }
        let record = body.split_to(length);
        if position > after {
            // Readers of a backup must see all of a transaction or nothing, so
            // lock everything first, in index order like all others.
            let mut writes = decode(record)?;
            writes.sort_by_key(|(key, _)| tables.index(key));
            let mut guards: Vec<(usize, _)> = Vec::new();
            for (key, _) in &writes {
                let index = tables.index(key);
                if guards.last().is_none_or(|(last, _)| *last != index) {
                    guards.push((index, tables.write(index)));
                }
            }
            let mut at = 0;
            for (key, write) in writes {
                while guards[at].0 != tables.index(&key) {
                    at += 1;
                }
                guards[at].1.apply(position, key, write);
            }
        }
    }
    body.is_empty().then_some(())
}

/// Replay one segment and return the sequence number after its last record.
/// `complete` is the first number of the next segment, if there is one.
fn replay(
    path: &Path,
    store: u64,
    mut next: u64,
    complete: Option<u64>,
    after: u64,
    tables: &Tables,
    epochs: &mut Epochs,
) -> Result<u64> {
    let file = File::options().read(true).write(true).open(path)?;
    let len = file.metadata()?.len();
    let mut offset = 0;
    loop {
        if complete == Some(next) {
            return Ok(next);
        }
        let batch = read_batch(&file, store, offset, len)?;
        let Some((header, body)) = batch else {
            break;
        };
        if header.first != next || !epochs.extend(next, header.epoch) {
            return Err(corrupt(path, offset));
        }
        let size = (HEADER + body.len()).next_multiple_of(BLOCK);
        apply(tables, next, header.records, body, after).ok_or_else(|| corrupt(path, offset))?;
        next += u64::from(header.records);
        offset += size as u64;
    }
    if complete.is_some() {
        return Err(corrupt(path, offset));
    }
    let mut at = offset + BLOCK as u64;
    while at < len {
        if read_header(&file, store, at, len)?.is_some() {
            return Err(corrupt(path, offset));
        }
        at += BLOCK as u64;
    }
    // Forget the torn batch before any new segment can follow this one.
    file.set_len(offset)?;
    file.sync_all()?;
    Ok(next)
}

fn read_header(file: &File, store: u64, offset: u64, len: u64) -> Result<Option<Header>> {
    if len.saturating_sub(offset) < HEADER as u64 {
        return Ok(None);
    }
    let mut bytes = [0; HEADER];
    file.read_exact_at(&mut bytes, offset)?;
    Ok(Header::decode(&bytes, store, offset))
}

fn read_batch(file: &File, store: u64, offset: u64, len: u64) -> Result<Option<(Header, Bytes)>> {
    let Some(header) = read_header(file, store, offset, len)? else {
        return Ok(None);
    };
    if header.body as u64 > len - offset - HEADER as u64 {
        return Ok(None);
    }
    let mut body = vec![0; header.body];
    file.read_exact_at(&mut body, offset + HEADER as u64)?;
    if crc32c(&body) != header.crc {
        return Ok(None);
    }
    Ok(Some((header, body.into())))
}

struct Segment {
    file: File,
    offset: u64,
    allocated: u64,
}

impl Segment {
    fn create(root: &Path, first: u64) -> Result<Self> {
        // An empty segment with this name may be left from an earlier open.
        let file = File::options()
            .write(true)
            .create(true)
            .truncate(true)
            .open(segment_path(root, first))?;
        file.sync_all()?;
        sync_directory(root)?;
        Ok(Self {
            file,
            offset: 0,
            allocated: 0,
        })
    }

    fn write(&mut self, store: u64, preallocate: u64, batch: &Batch, fault: &Faults) -> Result<()> {
        let body = &batch.body[..];
        let header = Header {
            epoch: batch.epoch,
            first: batch.first,
            records: batch.records,
            body: body.len(),
            crc: crc32c(body),
        };
        let size = (HEADER + body.len()).next_multiple_of(BLOCK);
        let mut frame = Vec::with_capacity(size);
        frame.extend_from_slice(&header.encode(store, self.offset));
        frame.extend_from_slice(body);
        frame.resize(size, 0);

        let end = self.offset + size as u64;
        if end > self.allocated && preallocate > 0 {
            let target = end.next_multiple_of(preallocate);
            let zeros = vec![0; (target - self.allocated).min(1 << 20) as usize];
            while self.allocated < target {
                let part = (target - self.allocated).min(zeros.len() as u64) as usize;
                self.file.write_all_at(&zeros[..part], self.allocated)?;
                self.allocated += part as u64;
            }
            self.file.sync_all()?;
        }
        #[cfg(not(test))]
        let () = fault;
        #[cfg(test)]
        if let Some(fault) = fault.lock().unwrap().take() {
            return Err(fault.strike(&self.file, self.offset, &frame));
        }
        self.file.write_all_at(&frame, self.offset)?;
        self.file.sync_data()?;
        self.offset = end;
        Ok(())
    }
}

#[derive(Default)]
struct Pending {
    /// Encoded records that the writer has not taken yet.
    body: Vec<u8>,
    records: u32,
    /// Sequence number of the last appended record.
    last: u64,
    /// The next batch must be the last of its segment.
    rotate: bool,
    /// Last sequence number of the most recently completed segment.
    rotated: u64,
    /// Bytes logged since the last checkpoint began.
    logged: u64,
    stop: bool,
}

/// State of the log that other replicas are compared with.
struct Written {
    epochs: Epochs,
    /// End of what the writer took. It may not be on this disk yet.
    last: u64,
    recent: VecDeque<Arc<Batch>>,
    bytes: usize,
}

pub(super) struct Shared {
    root: PathBuf,
    store: u64,
    options: LogOptions,
    /// Taken until all files are closed.
    lock: Mutex<Option<Arc<File>>>,
    pending: Mutex<Pending>,
    /// Wakes the writer.
    work: Condvar,
    /// Signals a completed rotation, a due checkpoint, and the end.
    changed: Condvar,
    epoch: AtomicU64,
    written: Mutex<Written>,
    /// Follows `written.last`, for tasks that send the log.
    progress: watch::Sender<u64>,
    quorum: Option<Mutex<Quorum>>,
    durable: AtomicU64,
    failed: AtomicBool,
    waiters: Mutex<Vec<(u64, oneshot::Sender<()>)>>,
    /// One checkpoint at a time.
    checkpoint: Mutex<()>,
    /// Set while a snapshot blocks commits.
    frozen: AtomicBool,
    /// First position of this primary. Everything that could have counted
    /// before is confirmed once this is.
    opening: AtomicU64,
    /// Replicas that need the current snapshot and log to stay.
    pins: AtomicUsize,
    #[cfg(test)]
    fault: Faults,
}

/// Keeps the snapshot and log files on disk.
pub(super) struct Pin(Arc<Shared>);

impl Drop for Pin {
    fn drop(&mut self) {
        self.0.pins.fetch_sub(1, Ordering::SeqCst);
        // The next batch looks at the size again.
    }
}

/// Which replicas have to confirm a commit, and what they confirmed.
pub(super) struct Quorum {
    pub(super) min_copies: usize,
    pub(super) lease: Duration,
    /// Position on this replica's disk.
    pub(super) synced: u64,
    pub(super) peers: BTreeMap<NodeId, Peer>,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct Peer {
    /// Commits and reads need this replica.
    pub(super) required: bool,
    /// It has the same log up to here, on disk.
    pub(super) matched: u64,
    /// Its log has commits that this one does not have.
    pub(super) diverged: bool,
    /// Send time of the latest message that it answered in this epoch.
    pub(super) answered: Option<Instant>,
}

impl Quorum {
    fn is_short(&self) -> bool {
        1 + self.peers.values().filter(|peer| peer.required).count() < self.min_copies
    }

    fn position(&self) -> Option<u64> {
        if self.is_short() {
            return None;
        }
        let required = self.peers.values().filter(|peer| peer.required);
        Some(required.fold(self.synced, |least, peer| least.min(peer.matched)))
    }

    /// No other replica can be primary before every one of these leases ended.
    fn leased(&self, now: Instant) -> bool {
        self.peers
            .values()
            .filter(|peer| peer.required)
            .all(|peer| {
                peer.answered
                    .is_some_and(|sent| now.saturating_duration_since(sent) < self.lease)
            })
    }
}

impl Shared {
    fn pending(&self) -> MutexGuard<'_, Pending> {
        self.pending.lock().expect("log lock")
    }

    pub(super) fn check(&self) -> Result<()> {
        if self.failed.load(Ordering::Acquire) {
            return Err(failed());
        }
        Ok(())
    }

    pub(super) fn fail(&self) {
        self.failed.store(true, Ordering::Release);
        self.waiters.lock().expect("waiters lock").clear();
        drop(self.pending());
        self.work.notify_all();
        self.changed.notify_all();
    }

    fn acknowledge(&self, position: u64) {
        // The caller might not be the one with the latest news.
        if self.durable.fetch_max(position, Ordering::AcqRel) >= position {
            return;
        }
        self.waiters
            .lock()
            .expect("waiters lock")
            .extract_if(.., |(wanted, _)| *wanted <= position)
            .for_each(|(_, waiter)| {
                let _ = waiter.send(());
            });
    }

    /// Change what is known about the replicas, and confirm what follows.
    pub(super) fn quorum<T>(&self, change: impl FnOnce(&mut Quorum) -> T) -> T {
        let mut quorum = self
            .quorum
            .as_ref()
            .expect("replicated log")
            .lock()
            .expect("quorum lock");
        let result = change(&mut quorum);
        let position = quorum.position();
        drop(quorum);
        // A failed log must not confirm anything any more.
        if let Some(position) = position
            && self.check().is_ok()
        {
            self.acknowledge(position);
        }
        result
    }

    fn synced(&self, position: u64) {
        if self.quorum.is_some() {
            self.quorum(|quorum| quorum.synced = position);
        } else {
            self.acknowledge(position);
        }
    }

    /// Whether no commit can count before another replica joins.
    fn is_short(&self) -> bool {
        self.quorum.is_some() && self.quorum(|quorum| quorum.is_short())
    }

    pub(super) fn durable_position(&self) -> u64 {
        self.durable.load(Ordering::Acquire)
    }

    /// Stamp later batches with this epoch.
    pub(super) fn set_epoch(&self, epoch: u64) {
        self.epoch.store(epoch, Ordering::Release);
    }

    pub(super) fn progress(&self) -> watch::Receiver<u64> {
        self.progress.subscribe()
    }

    /// Whether this log contains exactly the log that ends there.
    pub(super) fn contains(&self, last: u64, epoch: u64) -> bool {
        let written = self.written.lock().expect("written lock");
        last <= written.last && written.epochs.at(last) == Some(epoch)
    }

    pub(super) fn epoch_at(&self, position: u64) -> Option<u64> {
        self.written
            .lock()
            .expect("written lock")
            .epochs
            .at(position)
    }

    /// Consecutive batches from `next` on that are still in memory. `None` if
    /// they have to come from disk.
    pub(super) fn recent(&self, next: u64, bytes: usize) -> Option<Vec<Arc<Batch>>> {
        let written = self.written.lock().expect("written lock");
        if next > written.last {
            return Some(Vec::new());
        }
        let after = written.recent.partition_point(|batch| batch.first <= next);
        let start = after.checked_sub(1)?;
        let mut left = bytes;
        let mut found = Vec::new();
        for batch in written.recent.range(start..) {
            if batch.first < next {
                found.push(Arc::new((**batch).clone().from(next)?));
                continue;
            }
            if !found.is_empty() && batch.body.len() > left {
                break;
            }
            left = left.saturating_sub(batch.body.len());
            found.push(Arc::clone(batch));
        }
        Some(found)
    }

    pub(super) fn reader(&self, next: u64) -> Result<Option<Reader>> {
        Reader::seek(&self.root, self.store, next)
    }

    pub(super) fn pin(self: &Arc<Self>) -> Pin {
        self.pins.fetch_add(1, Ordering::SeqCst);
        // Wait for one that did not see the pin.
        drop(self.checkpoint.lock().expect("checkpoint lock"));
        Pin(Arc::clone(self))
    }

    /// The newest snapshot, after writing one if there is none. The log after
    /// it is on disk too while the pin exists.
    pub(super) fn latest(&self, _pin: &Pin, tables: &Tables) -> Result<Archive> {
        let levels = tables.levels().ok_or_else(failed)?;
        // The one from a time as a backup can contain commits that are still
        // not confirmed. Another replica would take them for confirmed, even
        // if they never are. A new one waits for them, or is exact.
        if let Some(found) = levels.archive()
            && found.last <= self.durable_position()
        {
            return Ok(found);
        }
        checkpoint(self, tables, true)?;
        let archive = levels.archive();
        archive.ok_or_else(|| super::invalid("the log is empty"))
    }
}

pub(super) struct Log {
    pub(super) shared: Arc<Shared>,
    tables: Arc<Tables>,
    threads: Mutex<Vec<JoinHandle<()>>>,
}

/// Take a prefix of whole records, at least one and at most [`BATCH`] bytes.
fn split(pending: &mut Pending) -> (Vec<u8>, u32) {
    if pending.body.len() <= BATCH {
        pending.records = 0;
        return (std::mem::take(&mut pending.body), 0);
    }
    let (mut end, mut taken) = (0, 0);
    while end < pending.body.len() {
        let length = u32::from_le_bytes(pending.body[end..end + 4].try_into().unwrap());
        let next = end + 4 + length as usize;
        if taken > 0 && next > BATCH {
            break;
        }
        end = next;
        taken += 1;
    }
    let rest = pending.body.split_off(end);
    pending.records -= taken;
    (std::mem::replace(&mut pending.body, rest), pending.records)
}

fn write_batches(shared: &Shared, mut journal: Journal) -> Result<()> {
    loop {
        let (batch, rotate) = {
            let mut pending = shared.pending();
            while pending.records == 0 && !pending.rotate && !pending.stop {
                shared.check()?;
                pending = shared.work.wait(pending).expect("log lock");
            }
            shared.check()?;
            if pending.records == 0 && !pending.rotate {
                return Ok(());
            }
            let records = pending.records;
            let (body, left) = split(&mut pending);
            let size = (HEADER + body.len()).next_multiple_of(BLOCK) as u64;
            pending.logged += size;
            if pending.logged >= shared.options.checkpoint_bytes {
                shared.changed.notify_all();
            }
            let batch = Batch {
                epoch: shared.epoch.load(Ordering::Acquire),
                first: journal.last + 1,
                records: records - left,
                body: body.into(),
            };
            let rotate = left == 0 && std::mem::take(&mut pending.rotate);
            (batch, rotate)
        };
        if batch.records > 0 {
            let batch = Arc::new(batch);
            if shared.quorum.is_some() {
                // The others can write it at the same time.
                let mut written = shared.written.lock().expect("written lock");
                written.epochs.extend(batch.first, batch.epoch);
                written.last = batch.last();
                written.bytes += batch.body.len();
                written.recent.push_back(Arc::clone(&batch));
                while written.bytes > RECENT && written.recent.len() > 1 {
                    let old = written.recent.pop_front().expect("not empty");
                    written.bytes -= old.body.len();
                }
                drop(written);
                shared.progress.send_replace(batch.last());
            }
            journal.append(&batch)?;
            shared.synced(journal.last);
        }
        if rotate {
            journal.rotate()?;
            shared.pending().rotated = journal.last;
            shared.changed.notify_all();
        }
    }
}

impl Log {
    /// Epoch and last confirmed position.
    pub(super) fn position(&self) -> (u64, u64) {
        let epoch = self.shared.epoch.load(Ordering::Acquire);
        (epoch, self.shared.durable_position())
    }

    pub(super) fn open(root: &Path, tables: Arc<Tables>, options: LogOptions) -> Result<Self> {
        let journal = Journal::recover(root, lock(root)?, None, &tables, options)?;
        let epoch = journal.epochs.last();
        Self::lead(journal, tables, options, epoch, None)
    }

    /// Start to accept commits.
    pub(super) fn lead(
        journal: Journal,
        tables: Arc<Tables>,
        options: LogOptions,
        epoch: u64,
        mut quorum: Option<Quorum>,
    ) -> Result<Self> {
        let last = journal.last;
        if journal.whole > last {
            return Err(incomplete());
        }
        if let Some(quorum) = &mut quorum {
            quorum.synced = last;
        }
        let confirmed = match &quorum {
            // The others may not have all of it.
            Some(quorum) => quorum.position().unwrap_or(0),
            None => last,
        };
        let shared = Arc::new(Shared {
            root: journal.root.clone(),
            store: journal.store,
            options,
            lock: Mutex::new(Some(Arc::clone(&journal.lock))),
            pending: Mutex::new(Pending {
                last,
                rotated: journal.snapshot,
                ..Pending::default()
            }),
            work: Condvar::new(),
            changed: Condvar::new(),
            epoch: AtomicU64::new(epoch),
            written: Mutex::new(Written {
                epochs: journal.epochs.clone(),
                last,
                recent: VecDeque::new(),
                bytes: 0,
            }),
            progress: watch::Sender::new(last),
            quorum: quorum.map(Mutex::new),
            durable: AtomicU64::new(confirmed),
            failed: AtomicBool::new(false),
            waiters: Mutex::default(),
            checkpoint: Mutex::default(),
            frozen: AtomicBool::new(false),
            opening: AtomicU64::new(0),
            pins: AtomicUsize::new(0),
            #[cfg(test)]
            fault: Arc::clone(&journal.fault),
        });
        let writer = std::thread::Builder::new().name("meta-log".into()).spawn({
            let shared = Arc::clone(&shared);
            move || {
                if write_batches(&shared, journal).is_err() {
                    shared.fail();
                }
            }
        })?;
        let checkpointer = std::thread::Builder::new()
            .name("meta-checkpoint".into())
            .spawn({
                let (shared, tables) = (Arc::clone(&shared), Arc::clone(&tables));
                move || checkpoint_when_due(&shared, &tables)
            })?;
        Ok(Self {
            shared,
            tables,
            threads: Mutex::new(vec![writer, checkpointer]),
        })
    }

    pub(super) fn check(&self) -> Result<()> {
        self.shared.check()
    }

    /// Fail early instead of waiting for a lock.
    pub(super) fn check_writable(&self) -> Result<()> {
        if self.shared.frozen.load(Ordering::Acquire) {
            return Err(ThreeFsError::new(
                StatusCode::Unavailable,
                "too few metadata replicas, one is getting a snapshot",
            ));
        }
        Ok(())
    }

    /// Queue one record. The caller holds the locks of all its partitions.
    pub(super) fn append(&self, record: &[u8]) -> Result<u64> {
        let mut pending = self.shared.pending();
        self.shared.check()?;
        if pending.body.len() + record.len() > MAX_BODY {
            return Err(super::conflict()); // far behind the disk, try later
        }
        pending.body.extend_from_slice(record);
        pending.records += 1;
        pending.last += 1;
        let position = pending.last;
        let first = pending.records == 1;
        drop(pending);
        if first {
            self.shared.work.notify_one();
        }
        Ok(position)
    }

    /// Wait until no failure that the store tolerates can undo this position.
    pub(super) async fn durable(&self, position: u64) -> Result<()> {
        let shared = &self.shared;
        if shared.durable_position() >= position {
            return Ok(());
        }
        let receiver = {
            let mut waiters = shared.waiters.lock().expect("waiters lock");
            // The position is published before this lock is taken.
            if shared.durable_position() >= position {
                return Ok(());
            }
            shared.check()?;
            let (sender, receiver) = oneshot::channel();
            waiters.push((position, sender));
            receiver
        };
        if shared.quorum.is_none() {
            return receiver.await.map_err(|_| failed());
        }
        match tokio::time::timeout(PATIENCE, receiver).await {
            Ok(result) => result.map_err(|_| failed()),
            Err(_) => Err(ThreeFsError::new(
                StatusCode::TimedOut,
                "too few metadata replicas confirmed the change, its outcome is unknown",
            )),
        }
    }

    /// Like `durable`, and make sure that reads up to here were current.
    pub(super) async fn current(&self, position: u64) -> Result<()> {
        self.durable(position).await?;
        self.shared.check()?;
        if self.shared.quorum.is_some()
            && !self.shared.quorum(|quorum| quorum.leased(Instant::now()))
        {
            return Err(ThreeFsError::new(
                StatusCode::Unavailable,
                "this metadata replica might not be the primary any more",
            ));
        }
        Ok(())
    }

    /// Append an empty record, so that later epochs know there was this one.
    pub(super) fn begin_epoch(&self) -> Result<()> {
        let position = self.append(&[0; 4])?;
        self.shared.opening.store(position, Ordering::Release);
        Ok(())
    }

    /// A position, and its epoch, that is not before any commit confirmed so
    /// far, by this primary or an earlier one.
    pub(super) async fn index(&self) -> Result<(u64, u64)> {
        self.current(self.shared.opening.load(Ordering::Acquire))
            .await?;
        let position = self.shared.durable_position();
        let epoch = self.shared.epoch_at(position).ok_or_else(failed)?;
        Ok((position, epoch))
    }

    pub(super) fn checkpoint(&self) -> Result<()> {
        checkpoint(&self.shared, &self.tables, false)
    }

    /// Stop with an error for everyone who still waits, and close the files.
    pub(super) fn halt(&self) {
        self.shared.fail();
        self.join();
    }

    fn join(&self) {
        for thread in std::mem::take(&mut *self.threads.lock().expect("threads lock")) {
            let _ = thread.join();
        }
        // One on another thread can have begun before.
        let _last = self.shared.checkpoint.lock().expect("checkpoint lock");
        if let Some(levels) = self.tables.levels() {
            levels.pause();
        }
        self.shared.lock.lock().expect("file lock").take();
    }

    #[cfg(test)]
    pub(super) fn inject(&self, fault: super::tests::Fault) {
        *self.shared.fault.lock().unwrap() = Some(fault);
    }
}

fn checkpoint_when_due(shared: &Shared, tables: &Tables) {
    loop {
        let mut pending = shared.pending();
        while pending.logged < shared.options.checkpoint_bytes
            && !pending.stop
            && shared.check().is_ok()
        {
            pending = shared.changed.wait(pending).expect("log lock");
        }
        if pending.stop || shared.check().is_err() {
            return;
        }
        drop(pending);
        if shared.pins.load(Ordering::SeqCst) > 0 {
            std::thread::sleep(Duration::from_millis(50));
            continue;
        }
        // The log keeps everything, so a failed snapshot is not fatal. Try
        // again after as much new log.
        let _ = checkpoint(shared, tables, false);
    }
}

/// Close the current segment, then write out the tables while commits go on.
///
/// The snapshot can contain any part of the later commits. Replaying all of
/// the later log over it in order still gives the exact state. For each key
/// the last operation since the segment boundary decides, and `Max` on a value
/// that already includes it changes nothing.
///
/// Such a snapshot must not contain commits that never count, because it can
/// go to a replica that later follows another primary. While no commit can
/// count, nobody loses much by blocking them. The snapshot then is exact, and
/// the epoch of its position tells whether it belongs to a log.
fn checkpoint(shared: &Shared, tables: &Tables, pinned: bool) -> Result<()> {
    let _one = shared.checkpoint.lock().expect("checkpoint lock");
    let lock = shared.lock.lock().expect("file lock").clone();
    let lock = lock.ok_or_else(failed)?;
    if !pinned && shared.pins.load(Ordering::SeqCst) > 0 {
        return Err(ThreeFsError::new(
            StatusCode::Unavailable,
            "another replica is copying the current snapshot",
        ));
    }
    let exact = shared.is_short();
    let _thaw = Thaw(&shared.frozen);
    let view = if exact {
        shared.frozen.store(true, Ordering::Release);
        View::frozen(tables)
    } else {
        View::Changing(tables)
    };
    let position = {
        let mut pending = shared.pending();
        pending.logged = 0;
        pending.rotate = true;
        let floor = pending.last;
        shared.work.notify_one();
        while pending.rotate || pending.rotated < floor {
            shared.check()?;
            if pending.stop {
                return Err(failed());
            }
            pending = shared.changed.wait(pending).expect("log lock");
        }
        pending.rotated
    };
    let epoch = match shared.quorum {
        Some(_) => shared.epoch_at(position),
        None => Some(shared.epoch.load(Ordering::Acquire)),
    };
    let epoch = epoch.ok_or_else(failed)?;
    let end = (position, epoch);
    snapshot(&shared.root, &lock, tables, view, end, |read| {
        shared.check()?;
        if !read || exact {
            return Ok(());
        }
        // The tables run ahead of the disk. Publish only durable commits.
        let written = shared.pending().last;
        while shared.durable_position() < written {
            shared.check()?;
            if shared.is_short() {
                return Err(failed());
            }
            std::thread::sleep(Duration::from_micros(200));
        }
        Ok(())
    })
}

struct Thaw<'a>(&'a AtomicBool);

impl Drop for Thaw<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

impl Drop for Log {
    fn drop(&mut self) {
        self.shared.pending().stop = true;
        self.shared.work.notify_all();
        self.shared.changed.notify_all();
        self.join();
    }
}
