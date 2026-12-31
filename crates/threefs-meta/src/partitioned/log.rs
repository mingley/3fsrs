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
//! | 24 | 8 | Sequence number of the first record |
//! | 32 | 4 | Number of records |
//! | 36 | 4 | Body length |
//! | 40 | 4 | CRC32C of the body |
//! | 44 | 4 | CRC32C of the 44 bytes before |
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

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::thread::JoinHandle;
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::{Buf, Bytes};
use threefs_core::{Result, StatusCode, ThreeFsError, crc32c};
use tokio::sync::oneshot;

use super::{Key, Tables, Write, checkpoint};

const MAGIC: &[u8; 8] = b"3FMLOG\0\x01";
const HEADER: usize = 48;
const BLOCK: usize = 4096;
/// Tag and lengths of one operation.
pub(super) const OPERATION: usize = 7;
const MAX_BODY: usize = 1 << 30;

const SET: u8 = 1;
const CLEAR: u8 = 2;
const MAX: u8 = 3;

#[derive(Debug, Clone, Copy)]
pub struct LogOptions {
    /// Snapshot the store once this many bytes were logged since the last
    /// snapshot, or as many as that snapshot had if that is more. Replay work
    /// at open is thereby at most proportional to the data.
    pub checkpoint_bytes: u64,
    /// Zero-fill the log this far ahead. Later syncs then do not have to
    /// journal a change of the file's size or extents.
    pub preallocate_bytes: u64,
}

impl Default for LogOptions {
    fn default() -> Self {
        Self {
            checkpoint_bytes: 256 << 20,
            preallocate_bytes: 8 << 20,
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
        out[24..32].copy_from_slice(&self.first.to_le_bytes());
        out[32..36].copy_from_slice(&self.records.to_le_bytes());
        out[36..40].copy_from_slice(&(self.body as u32).to_le_bytes());
        out[40..44].copy_from_slice(&self.crc.to_le_bytes());
        let crc = crc32c(&out[..44]);
        out[44..].copy_from_slice(&crc.to_le_bytes());
        out
    }

    /// `None` unless this is an intact header of this store at this offset.
    fn decode(bytes: &[u8; HEADER], store: u64, offset: u64) -> Option<Self> {
        let u64_at = |at: usize| u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap());
        let u32_at = |at: usize| u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap());
        let good = u32_at(44) == crc32c(&bytes[..44])
            && bytes[..8] == *MAGIC
            && u64_at(8) == store
            && u64_at(16) == offset;
        good.then(|| Self {
            first: u64_at(24),
            records: u32_at(32),
            body: u32_at(36) as usize,
            crc: u32_at(40),
        })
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
    checkpoint_after: u64,
    stop: bool,
}

struct Shared {
    root: PathBuf,
    store: u64,
    options: LogOptions,
    pending: Mutex<Pending>,
    /// Wakes the writer.
    work: Condvar,
    /// Signals a completed rotation, a due checkpoint, and the end.
    changed: Condvar,
    durable: AtomicU64,
    failed: AtomicBool,
    waiters: Mutex<Vec<(u64, oneshot::Sender<()>)>>,
    /// One checkpoint at a time.
    checkpoint: Mutex<()>,
    #[cfg(test)]
    fault: Mutex<Option<super::tests::Fault>>,
}

impl Shared {
    fn pending(&self) -> MutexGuard<'_, Pending> {
        self.pending.lock().expect("log lock")
    }

    fn check(&self) -> Result<()> {
        if self.failed.load(Ordering::Acquire) {
            return Err(failed());
        }
        Ok(())
    }

    fn fail(&self) {
        self.failed.store(true, Ordering::Release);
        self.waiters.lock().expect("waiters lock").clear();
        drop(self.pending());
        self.changed.notify_all();
    }

    fn acknowledge(&self, position: u64) {
        self.durable.store(position, Ordering::Release);
        self.waiters
            .lock()
            .expect("waiters lock")
            .extract_if(.., |(wanted, _)| *wanted <= position)
            .for_each(|(_, waiter)| {
                let _ = waiter.send(());
            });
    }
}

pub(super) struct Log {
    shared: Arc<Shared>,
    tables: Arc<Tables>,
    writer: Option<JoinHandle<()>>,
    checkpointer: Option<JoinHandle<()>>,
    /// Holds the lock on the directory.
    _lock: File,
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

/// Load or create the random identity that ties log batches to this store.
fn identity(root: &Path) -> Result<u64> {
    let path = root.join("identity");
    match fs::read(&path) {
        Ok(bytes) => {
            let fields = bytes.first_chunk::<8>().zip(bytes.get(8..12));
            match fields {
                Some((id, crc)) if bytes.len() == 12 && crc == crc32c(id).to_le_bytes() => {
                    Ok(u64::from_le_bytes(*id))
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
            let mixed = now.as_nanos() as u64 ^ u64::from(std::process::id()).rotate_left(40);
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

/// Replay one segment and return the sequence number after its last record.
/// `complete` is the first number of the next segment, if there is one.
fn replay(
    path: &Path,
    store: u64,
    mut next: u64,
    complete: Option<u64>,
    after: u64,
    tables: &Tables,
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
        if header.first != next {
            return Err(corrupt(path, offset));
        }
        let size = (HEADER + body.len()).next_multiple_of(BLOCK);
        let mut body = body;
        for _ in 0..header.records {
            let record = match body.try_get_u32_le() {
                Ok(length) if length as usize <= body.len() => body.split_to(length as usize),
                _ => return Err(corrupt(path, offset)),
            };
            if next > after {
                let writes = decode(record).ok_or_else(|| corrupt(path, offset))?;
                for (key, write) in writes {
                    tables.write(tables.index(&key)).apply(next, key, write);
                }
            }
            next += 1;
        }
        if !body.is_empty() {
            return Err(corrupt(path, offset));
        }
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

    fn write(&mut self, shared: &Shared, first: u64, records: u32, body: &[u8]) -> Result<()> {
        let header = Header {
            first,
            records,
            body: body.len(),
            crc: crc32c(body),
        };
        let size = (HEADER + body.len()).next_multiple_of(BLOCK);
        let mut frame = Vec::with_capacity(size);
        frame.extend_from_slice(&header.encode(shared.store, self.offset));
        frame.extend_from_slice(body);
        frame.resize(size, 0);

        let end = self.offset + size as u64;
        if end > self.allocated && shared.options.preallocate_bytes > 0 {
            let target = end.next_multiple_of(shared.options.preallocate_bytes);
            let zeros = vec![0; (target - self.allocated).min(1 << 20) as usize];
            while self.allocated < target {
                let part = (target - self.allocated).min(zeros.len() as u64) as usize;
                self.file.write_all_at(&zeros[..part], self.allocated)?;
                self.allocated += part as u64;
            }
            self.file.sync_all()?;
        }
        #[cfg(test)]
        if let Some(fault) = shared.fault.lock().unwrap().take() {
            return Err(fault.strike(&self.file, self.offset, &frame));
        }
        self.file.write_all_at(&frame, self.offset)?;
        self.file.sync_data()?;
        self.offset = end;
        Ok(())
    }
}

fn write_batches(shared: &Shared, mut segment: Segment) -> Result<()> {
    let mut body = Vec::new();
    loop {
        let (records, last, rotate) = {
            let mut pending = shared.pending();
            while pending.records == 0 && !pending.rotate && !pending.stop {
                pending = shared.work.wait(pending).expect("log lock");
            }
            if pending.records == 0 && !pending.rotate {
                return Ok(());
            }
            body.clear();
            std::mem::swap(&mut body, &mut pending.body);
            let size = (HEADER + body.len()).next_multiple_of(BLOCK) as u64;
            pending.logged += size;
            if pending.logged >= pending.checkpoint_after {
                shared.changed.notify_all();
            }
            (
                std::mem::take(&mut pending.records),
                pending.last,
                std::mem::take(&mut pending.rotate),
            )
        };
        if records > 0 {
            let first = last + 1 - u64::from(records);
            segment.write(shared, first, records, &body)?;
            shared.acknowledge(last);
        }
        if rotate {
            segment = Segment::create(&shared.root, last + 1)?;
            shared.pending().rotated = last;
            shared.changed.notify_all();
        }
    }
}

impl Log {
    pub(super) fn open(root: &Path, tables: Arc<Tables>, options: LogOptions) -> Result<Self> {
        fs::create_dir_all(root)?;
        let lock = File::options()
            .write(true)
            .create(true)
            .truncate(false)
            .open(root.join("lock"))?;
        lock.try_lock().map_err(|_| {
            ThreeFsError::new(StatusCode::Unavailable, "metadata store is already open")
        })?;
        let store = identity(root)?;

        let snapshot = checkpoint::load(root, store, &tables)?;
        let segments = numbered(root, "log")?;
        // Segments up to the snapshot are only left if their removal was
        // interrupted. The snapshot covers them.
        let skip = segments
            .iter()
            .rposition(|(first, _)| *first <= snapshot.position + 1)
            .unwrap_or(0);
        let mut next = snapshot.position + 1;
        for (at, (first, path)) in segments.iter().enumerate().skip(skip) {
            if *first > next || (at > skip && *first != next) {
                return Err(corrupt(path, 0));
            }
            let complete = segments.get(at + 1).map(|(first, _)| *first);
            next = replay(path, store, *first, complete, snapshot.position, &tables)?;
        }
        if segments.is_empty() && snapshot.position > 0 || next <= snapshot.position {
            return Err(corrupt(&segment_path(root, snapshot.position + 1), 0));
        }

        let last = next - 1;
        let segment = Segment::create(root, next)?;
        let shared = Arc::new(Shared {
            root: root.to_owned(),
            store,
            options,
            pending: Mutex::new(Pending {
                last,
                rotated: snapshot.position,
                checkpoint_after: options.checkpoint_bytes.max(snapshot.bytes),
                ..Pending::default()
            }),
            work: Condvar::new(),
            changed: Condvar::new(),
            durable: AtomicU64::new(last),
            failed: AtomicBool::new(false),
            waiters: Mutex::default(),
            checkpoint: Mutex::default(),
            #[cfg(test)]
            fault: Mutex::default(),
        });
        let writer = std::thread::Builder::new().name("meta-log".into()).spawn({
            let shared = Arc::clone(&shared);
            move || {
                if write_batches(&shared, segment).is_err() {
                    shared.fail();
                }
            }
        })?;
        let checkpointer = std::thread::Builder::new()
            .name("meta-checkpoint".into())
            .spawn({
                let (shared, tables) = (Arc::clone(&shared), Arc::clone(&tables));
                move || {
                    loop {
                        let mut pending = shared.pending();
                        while pending.logged < pending.checkpoint_after
                            && !pending.stop
                            && shared.check().is_ok()
                        {
                            pending = shared.changed.wait(pending).expect("log lock");
                        }
                        if pending.stop || shared.check().is_err() {
                            return;
                        }
                        drop(pending);
                        // The log keeps everything, so a failed snapshot is
                        // not fatal. Try again after as much new log.
                        let _ = checkpoint(&shared, &tables);
                    }
                }
            })?;
        Ok(Self {
            shared,
            tables,
            writer: Some(writer),
            checkpointer: Some(checkpointer),
            _lock: lock,
        })
    }

    pub(super) fn check(&self) -> Result<()> {
        self.shared.check()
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

    pub(super) async fn durable(&self, position: u64) -> Result<()> {
        let shared = &self.shared;
        if shared.durable.load(Ordering::Acquire) >= position {
            return Ok(());
        }
        let receiver = {
            let mut waiters = shared.waiters.lock().expect("waiters lock");
            // The writer publishes its state before it takes this lock.
            if shared.durable.load(Ordering::Acquire) >= position {
                return Ok(());
            }
            shared.check()?;
            let (sender, receiver) = oneshot::channel();
            waiters.push((position, sender));
            receiver
        };
        receiver.await.map_err(|_| failed())
    }

    pub(super) fn checkpoint(&self) -> Result<()> {
        checkpoint(&self.shared, &self.tables)
    }

    #[cfg(test)]
    pub(super) fn inject(&self, fault: super::tests::Fault) {
        *self.shared.fault.lock().unwrap() = Some(fault);
    }
}

/// Close the current segment, then write out the tables while commits go on.
///
/// The snapshot can contain any part of the later commits. Replaying all of
/// the later log over it in order still gives the exact state. For each key
/// the last operation since the segment boundary decides, and `Max` on a value
/// that already includes it changes nothing.
fn checkpoint(shared: &Shared, tables: &Tables) -> Result<()> {
    let _one = shared.checkpoint.lock().expect("checkpoint lock");
    let position = {
        let mut pending = shared.pending();
        pending.logged = 0;
        pending.rotate = true;
        let floor = pending.last;
        shared.work.notify_one();
        while pending.rotate || pending.rotated < floor {
            shared.check()?;
            pending = shared.changed.wait(pending).expect("log lock");
        }
        pending.rotated
    };
    let bytes = checkpoint::store(&shared.root, shared.store, position, tables, || {
        // The tables run ahead of the disk. Publish only durable commits.
        let written = shared.pending().last;
        while shared.durable.load(Ordering::Acquire) < written {
            shared.check()?;
            std::thread::sleep(std::time::Duration::from_micros(200));
        }
        Ok(())
    })?;
    shared.pending().checkpoint_after = shared.options.checkpoint_bytes.max(bytes);
    for (first, path) in numbered(&shared.root, "log")? {
        if first <= position {
            fs::remove_file(path)?;
        }
    }
    for (old, path) in numbered(&shared.root, "checkpoint")? {
        if old < position {
            fs::remove_file(path)?;
        }
    }
    sync_directory(&shared.root)?;
    Ok(())
}

impl Drop for Log {
    fn drop(&mut self) {
        self.shared.pending().stop = true;
        self.shared.work.notify_all();
        self.shared.changed.notify_all();
        for thread in [self.writer.take(), self.checkpointer.take()] {
            let _ = thread.map(JoinHandle::join);
        }
    }
}
