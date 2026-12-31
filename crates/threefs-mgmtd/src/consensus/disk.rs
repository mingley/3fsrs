//! Crash-safe files behind one manager. `manager.snapshot` holds the state
//! through some entry and the current members. `manager.log` holds the term,
//! the vote and later entries. Every sync appends exactly one checksummed
//! record, so only the last record can be torn by a crash. A damaged record
//! before a valid one means lost data and stops the manager.
//!
//! Damage to the very last record looks like a torn write and is dropped.
//! The entry then still exists on the other managers that confirmed it.

use std::collections::VecDeque;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use threefs_core::{NodeId, Result, StatusCode, ThreeFsError, crc32c};

use super::core::{Stored, Writes};
use super::message::{Entry, Snapshot, entries_of, put_entries, put_snapshot, snapshot_of};
use crate::store::Exclusive;

const SNAPSHOT: &str = "manager.snapshot";
const LOG: &str = "manager.log";
const PENDING: &str = ".manager.pending";
const LOCK: &str = "manager.lock";
const SNAPSHOT_MAGIC: &[u8; 8] = b"3FSMGS\0\x01";
const LOG_MAGIC: &[u8; 8] = b"3FSMGL\0\x01";
/// Record length, checksum of the body, checksum of these eight bytes.
const HEADER: usize = 12;
const MAX_FILE: u64 = 1 << 30;

fn corrupt(message: &str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::ChecksumMismatch, message)
}

/// Where a manager keeps its durable state. After a failed write the state
/// on disk is unknown, so the manager must stop and reopen it.
pub trait Disk: Send {
    fn write(&mut self, writes: &Writes) -> Result<()>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Identity {
    pub cluster: u64,
    pub node: NodeId,
}

fn frame(magic: &[u8], fill: impl FnOnce(&mut BytesMut)) -> Result<BytesMut> {
    let mut out = BytesMut::from(magic);
    out.put_bytes(0, HEADER);
    fill(&mut out);
    let body = magic.len() + HEADER;
    let len = u32::try_from(out.len() - body)
        .map_err(|_| ThreeFsError::new(StatusCode::InvalidArgument, "oversized log record"))?;
    let crc = crc32c(&out[body..]);
    let mut header = &mut out[magic.len()..body];
    header.put_u32(len);
    header.put_u32(crc);
    let check = crc32c(&out[magic.len()..magic.len() + 8]);
    out[body - 4..body].copy_from_slice(&check.to_be_bytes());
    Ok(out)
}

/// The body of the record at the start of `bytes`, and its total length.
fn unframe(bytes: &Bytes) -> Option<(Bytes, usize)> {
    let mut header = bytes.get(..HEADER)?;
    let checked = crc32c(&header[..8]);
    let (len, crc, check) = (header.get_u32(), header.get_u32(), header.get_u32());
    let end = HEADER.checked_add(len as usize)?;
    if check != checked || end > bytes.len() {
        return None;
    }
    let body = bytes.slice(HEADER..end);
    (crc32c(&body) == crc).then_some((body, end))
}

fn put_identity(out: &mut BytesMut, identity: Identity) {
    out.put_u64(identity.cluster);
    out.put_u32(identity.node.get());
}

fn identity_of(body: &mut Bytes) -> Result<Identity> {
    if body.len() < 12 {
        return Err(corrupt("invalid manager identity"));
    }
    Ok(Identity {
        cluster: body.get_u64(),
        node: NodeId(body.get_u32()),
    })
}

fn put_record(out: &mut BytesMut, term: u64, vote: Option<NodeId>, first: u64, entries: &[Entry]) {
    out.put_u64(term);
    out.put_u8(vote.is_some().into());
    out.put_u32(vote.map_or(0, NodeId::get));
    out.put_u64(first);
    put_entries(out, entries);
}

fn replay(stored: &mut Stored, mut body: Bytes) -> Result<()> {
    if body.len() < 21 {
        return Err(corrupt("invalid manager log record"));
    }
    stored.term = body.get_u64();
    let voted = body.get_u8() != 0;
    let vote = NodeId(body.get_u32());
    stored.vote = voted.then_some(vote);
    let first = body.get_u64();
    let entries = entries_of(&mut body)?;
    if !body.is_empty() {
        return Err(corrupt("invalid manager log record"));
    }
    if entries.is_empty() {
        return Ok(());
    }
    stored.splice(first, entries)
}

fn read(path: &Path) -> Result<Bytes> {
    let mut file = File::open(path)?;
    if file.metadata()?.len() > MAX_FILE {
        return Err(corrupt("oversized manager file"));
    }
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    Ok(bytes.into())
}

fn publish(root: &Path, directory: &File, name: &str, bytes: &[u8]) -> Result<()> {
    let pending = root.join(PENDING);
    match fs::remove_file(&pending) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error.into()),
        _ => {}
    }
    let mut file = File::create_new(&pending)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    fs::rename(pending, root.join(name))?;
    directory.sync_all()?;
    Ok(())
}

fn snapshot_file(identity: Identity, snapshot: &Snapshot) -> Result<BytesMut> {
    frame(SNAPSHOT_MAGIC, |out| {
        put_identity(out, identity);
        put_snapshot(out, snapshot);
    })
}

fn log_file(identity: Identity, stored: &Stored) -> Result<BytesMut> {
    let mut out = frame(LOG_MAGIC, |out| {
        put_identity(out, identity);
        out.put_u64(stored.base_index);
        out.put_u64(stored.base_term);
    })?;
    let entries: Vec<_> = stored.entries.iter().cloned().collect();
    out.extend_from_slice(&frame(&[], |out| {
        put_record(
            out,
            stored.term,
            stored.vote,
            stored.base_index + 1,
            &entries,
        );
    })?);
    Ok(out)
}

pub struct FileDisk {
    _lock: Exclusive,
    root: PathBuf,
    directory: File,
    identity: Identity,
    log: File,
    poisoned: bool,
}

impl FileDisk {
    /// Create the files of a new manager. Refuses a directory with any
    /// content. Never use this to repair an existing manager, since votes
    /// and entries it confirmed would be forgotten. Add a new ID instead.
    pub fn format(root: &Path, identity: Identity, snapshot: Snapshot) -> Result<()> {
        fs::create_dir_all(root)?;
        let root = root.canonicalize()?;
        if fs::read_dir(&root)?.next().is_some() {
            return Err(ThreeFsError::new(
                StatusCode::AlreadyExists,
                "manager directory is not empty",
            ));
        }
        let directory = File::open(&root)?;
        let _lock = Exclusive::acquire(&root.join(LOCK))?;
        let stored = Stored::new(snapshot);
        publish(
            &root,
            &directory,
            SNAPSHOT,
            &snapshot_file(identity, &stored.snapshot)?,
        )?;
        // The log makes the directory usable, so it comes last.
        publish(&root, &directory, LOG, &log_file(identity, &stored)?)?;
        if let Some(parent) = root.parent() {
            File::open(parent)?.sync_all()?;
        }
        Ok(())
    }

    pub fn open(root: &Path) -> Result<(Self, Identity, Stored)> {
        let root = root.canonicalize()?;
        for name in [LOG, SNAPSHOT] {
            if !root.join(name).try_exists()? {
                return Err(ThreeFsError::new(
                    StatusCode::NotFound,
                    format!("not a formatted manager directory (no {name})"),
                ));
            }
        }
        let directory = File::open(&root)?;
        let lock = Exclusive::acquire(&root.join(LOCK))?;

        let mut file = read(&root.join(SNAPSHOT))?;
        if !file.starts_with(SNAPSHOT_MAGIC) {
            return Err(corrupt("unsupported manager snapshot"));
        }
        file.advance(SNAPSHOT_MAGIC.len());
        let (mut body, end) = unframe(&file).ok_or_else(|| corrupt("damaged manager snapshot"))?;
        let identity = identity_of(&mut body)?;
        let snapshot = snapshot_of(&mut body)?;
        if !body.is_empty() || end != file.len() {
            return Err(corrupt("trailing data in manager snapshot"));
        }

        let mut file = read(&root.join(LOG))?;
        let total = file.len();
        if !file.starts_with(LOG_MAGIC) {
            return Err(corrupt("unsupported manager log"));
        }
        file.advance(LOG_MAGIC.len());
        let (mut body, end) = unframe(&file).ok_or_else(|| corrupt("damaged manager log"))?;
        file.advance(end);
        if identity_of(&mut body)? != identity || body.len() != 16 {
            return Err(corrupt("log and snapshot belong to different managers"));
        }
        let mut stored = Stored {
            term: 0,
            vote: None,
            base_index: body.get_u64(),
            base_term: body.get_u64(),
            snapshot: Arc::new(snapshot),
            entries: VecDeque::new(),
        };
        let mut records = 0;
        while let Some((body, end)) = unframe(&file) {
            replay(&mut stored, body)?;
            file.advance(end);
            records += 1;
        }
        // The first record is part of the file's atomic creation.
        if records == 0 || (1..file.len()).any(|at| unframe(&file.slice(at..)).is_some()) {
            return Err(corrupt("damaged record inside the manager log"));
        }
        let valid = (total - file.len()) as u64;
        let mut disk = Self {
            _lock: lock,
            log: OpenOptions::new().append(true).open(root.join(LOG))?,
            root,
            directory,
            identity,
            poisoned: false,
        };
        if !file.is_empty() {
            disk.log.set_len(valid)?;
        }
        // Also confirms a record whose sync had not finished.
        disk.log.sync_all()?;
        let snapshot = Arc::clone(&stored.snapshot);
        if stored.base_index > snapshot.index {
            return Err(corrupt("gap between manager snapshot and log"));
        }
        if stored.term_at(snapshot.index) != Some(snapshot.term) {
            // A crash between the two renames of an installed snapshot.
            if stored.term < snapshot.term {
                stored.term = snapshot.term;
                stored.vote = None;
            }
            stored.install(snapshot);
            disk.rewrite(&stored)?;
        }
        Ok((disk, identity, stored))
    }

    fn rewrite(&mut self, stored: &Stored) -> Result<()> {
        let bytes = log_file(self.identity, stored)?;
        publish(&self.root, &self.directory, LOG, &bytes)?;
        self.log = OpenOptions::new().append(true).open(self.root.join(LOG))?;
        Ok(())
    }
}

impl Disk for FileDisk {
    fn write(&mut self, writes: &Writes) -> Result<()> {
        if self.poisoned {
            return Err(ThreeFsError::new(
                StatusCode::Unavailable,
                "manager files require recovery",
            ));
        }
        self.poisoned = true;
        if let Some(stored) = &writes.image {
            let bytes = snapshot_file(self.identity, &stored.snapshot)?;
            publish(&self.root, &self.directory, SNAPSHOT, &bytes)?;
            self.rewrite(stored)?;
        } else {
            let record = frame(&[], |out| {
                put_record(out, writes.term, writes.vote, writes.first, &writes.entries);
            })?;
            self.log.write_all(&record)?;
            self.log.sync_data()?;
        }
        self.poisoned = false;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::message::{Membership, Payload};
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    const IDENTITY: Identity = Identity {
        cluster: 5,
        node: NodeId(2),
    };

    struct Dir(PathBuf);

    impl Dir {
        fn new() -> Self {
            static SERIAL: AtomicUsize = AtomicUsize::new(0);
            let path = std::env::temp_dir().join(format!(
                "threefs-mgmtd-disk-{}-{}",
                std::process::id(),
                SERIAL.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for Dir {
        fn drop(&mut self) {
            fs::remove_dir_all(&self.0).unwrap();
        }
    }

    fn snapshot(index: u64, term: u64) -> Snapshot {
        Snapshot {
            index,
            term,
            membership: Membership::default(),
            data: Bytes::from(format!("state {index}")),
        }
    }

    fn writes(term: u64, first: u64, data: &[&'static str]) -> Writes {
        Writes {
            term,
            vote: Some(NodeId(term as u32)),
            first,
            entries: data
                .iter()
                .map(|data| Entry {
                    term,
                    payload: Payload::Data(Bytes::from_static(data.as_bytes())),
                })
                .collect(),
            image: None,
        }
    }

    fn state(stored: &Stored) -> (u64, Option<NodeId>, u64, u64, Vec<Entry>) {
        (
            stored.term,
            stored.vote,
            stored.snapshot.index,
            stored.base_index,
            stored.entries.iter().cloned().collect(),
        )
    }

    fn reopen(root: &Path) -> Result<Stored> {
        let (_, identity, stored) = FileDisk::open(root)?;
        assert_eq!(identity, IDENTITY);
        Ok(stored)
    }

    #[test]
    fn every_write_survives_and_only_the_last_can_be_torn() -> Result<()> {
        let dir = Dir::new();
        FileDisk::format(&dir.0, IDENTITY, snapshot(0, 0))?;
        assert!(FileDisk::format(&dir.0, IDENTITY, snapshot(0, 0)).is_err());
        let (mut disk, _, mut model) = FileDisk::open(&dir.0)?;
        assert_eq!(
            FileDisk::open(&dir.0).err().unwrap().code(),
            StatusCode::Unavailable
        );
        let log = dir.0.join(LOG);
        let mut ends = vec![(fs::metadata(&log)?.len() as usize, state(&model))];
        for writes in [
            writes(1, 1, &["a", "b", "c"]),
            writes(2, 4, &[]),
            writes(3, 2, &["d"]),
            writes(3, 3, &["e", "f"]),
        ] {
            disk.write(&writes)?;
            model.record(&writes)?;
            ends.push((fs::metadata(&log)?.len() as usize, state(&model)));
        }
        drop(disk);
        assert_eq!(state(&reopen(&dir.0)?), ends.last().unwrap().1);
        let bytes = fs::read(&log)?;
        for cut in ends[0].0..bytes.len() {
            fs::write(&log, &bytes[..cut])?;
            let (_, expected) = ends.iter().rev().find(|(end, _)| *end <= cut).unwrap();
            assert_eq!(state(&reopen(&dir.0)?), *expected, "cut at {cut}");
            // Recovery removed the torn part, so new records can follow.
            let (mut disk, _, _) = FileDisk::open(&dir.0)?;
            disk.write(&writes(9, u64::MAX, &[]))?;
            drop(disk);
            assert_eq!(reopen(&dir.0)?.term, 9);
        }
        let last = ends[ends.len() - 2].0;
        for at in 0..last {
            let mut damaged = bytes.clone();
            damaged[at] ^= 0x40;
            fs::write(&log, damaged)?;
            assert_eq!(
                reopen(&dir.0).unwrap_err().code(),
                StatusCode::ChecksumMismatch,
                "damage at {at}"
            );
        }
        Ok(())
    }

    #[test]
    fn a_crash_between_snapshot_and_log_keeps_the_newer_state() -> Result<()> {
        // The log contains the snapshot's entry, or conflicts with it, or
        // ends before it.
        for (term, index, kept) in [(1, 2, 3), (4, 2, 0), (4, 9, 0)] {
            let dir = Dir::new();
            FileDisk::format(&dir.0, IDENTITY, snapshot(0, 0))?;
            let (mut disk, _, mut model) = FileDisk::open(&dir.0)?;
            let first = writes(1, 1, &["a", "b", "c"]);
            disk.write(&first)?;
            model.record(&first)?;
            model.install(Arc::new(snapshot(index, term)));
            let file = snapshot_file(IDENTITY, &model.snapshot)?;
            publish(&disk.root, &disk.directory, SNAPSHOT, &file)?;
            drop(disk);
            for _ in 0..2 {
                let stored = reopen(&dir.0)?;
                assert_eq!(stored.snapshot, model.snapshot);
                assert_eq!(stored.entries.len(), kept);
                assert_eq!(stored.term, term);
                assert_eq!(stored.vote, (term == 1).then_some(NodeId(1)));
            }
            // A complete image also moves the start of the log.
            let (mut disk, _, mut stored) = FileDisk::open(&dir.0)?;
            stored.term = 7;
            stored.vote = None;
            disk.write(&Writes {
                image: Some(stored.clone()),
                ..writes(7, stored.last_index() + 1, &[])
            })?;
            disk.write(&writes(8, stored.last_index() + 1, &["z"]))?;
            drop(disk);
            let after = reopen(&dir.0)?;
            assert_eq!(after.last_index(), stored.last_index() + 1);
            assert_eq!((after.term, after.vote), (8, Some(NodeId(8))));
        }
        Ok(())
    }
}
