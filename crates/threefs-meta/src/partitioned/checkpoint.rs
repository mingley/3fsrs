//! Snapshots of all tables, so that the log before them can go.
//!
//! A file `checkpoint.N` covers every commit up to log position N, and can
//! contain parts of later ones. After a magic, the store identity, N and its epoch, it is
//! a sequence of blocks, each with a u32 length and a CRC32C. Entries are a u16
//! key length, a u32 value length, a u64 version, the key and the value. An
//! empty block and the total entry count end the file. A file only gets its
//! final name once it is complete and synced, so any damage is an error.

use std::fs::{self, File};
use std::io::{BufReader, BufWriter, Read};
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::RwLockReadGuard;

use bytes::{Buf, Bytes};
use threefs_core::{Result, crc32c};

use super::log::{corrupt, numbered, sync_directory};
use super::{Entry, Key, Table, Tables};

const MAGIC: &[u8; 8] = b"3FMSNP\0\x02";
/// Entries copied under one hold of a partition lock.
const PAGE: usize = 512;

#[derive(Default)]
pub(super) struct Loaded {
    pub(super) position: u64,
    pub(super) epoch: u64,
    pub(super) bytes: u64,
}

fn block(out: &mut impl std::io::Write, body: &[u8]) -> Result<u64> {
    out.write_all(&(body.len() as u32).to_le_bytes())?;
    out.write_all(&crc32c(body).to_le_bytes())?;
    out.write_all(body)?;
    Ok(body.len() as u64 + 8)
}

pub(super) fn path(root: &Path, position: u64) -> PathBuf {
    root.join(format!("checkpoint.{position:020}"))
}

/// Gives access to one table at a time, or to all at one moment.
pub(super) enum View<'a> {
    Changing(&'a Tables),
    Frozen(Vec<RwLockReadGuard<'a, Table>>),
}

impl<'a> View<'a> {
    pub(super) fn frozen(tables: &'a Tables) -> Self {
        Self::Frozen(
            (0..tables.partitions.len())
                .map(|p| tables.read(p))
                .collect(),
        )
    }

    fn count(&self) -> usize {
        match self {
            Self::Changing(tables) => tables.partitions.len(),
            Self::Frozen(tables) => tables.len(),
        }
    }

    fn with(&self, partition: usize, read: impl FnOnce(&Table)) {
        match self {
            Self::Changing(tables) => read(&tables.read(partition)),
            Self::Frozen(tables) => read(&tables[partition]),
        }
    }
}

/// Returns the file size. `settle` can stop the work after each page. It gets
/// true once all tables were read, before the snapshot can become visible.
pub(super) fn store(
    root: &Path,
    store: u64,
    position: u64,
    epoch: u64,
    tables: &View<'_>,
    settle: impl Fn(bool) -> Result<()>,
) -> Result<u64> {
    let temporary = root.join("snapshot.new");
    let mut out = BufWriter::with_capacity(1 << 20, File::create(&temporary)?);
    let mut start = MAGIC.to_vec();
    start.extend_from_slice(&store.to_le_bytes());
    start.extend_from_slice(&position.to_le_bytes());
    start.extend_from_slice(&epoch.to_le_bytes());
    let mut bytes = block(&mut out, &start)?;
    let mut count = 0_u64;
    let mut body = Vec::new();
    for partition in 0..tables.count() {
        let mut after: Option<Key> = None;
        loop {
            body.clear();
            let mut page = 0;
            tables.with(partition, |table| {
                let begin = after.as_deref().map_or(Bound::Unbounded, Bound::Excluded);
                let mut last = None;
                for (key, entry) in table
                    .entries
                    .range::<[u8], _>((begin, Bound::Unbounded))
                    .take(PAGE)
                {
                    body.extend_from_slice(&(key.len() as u16).to_le_bytes());
                    body.extend_from_slice(&(entry.value.len() as u32).to_le_bytes());
                    body.extend_from_slice(&entry.version.to_le_bytes());
                    body.extend_from_slice(key);
                    body.extend_from_slice(&entry.value);
                    page += 1;
                    last = Some(key);
                    if body.len() > 1 << 20 {
                        break;
                    }
                }
                after = last.cloned();
            });
            if page == 0 {
                break;
            }
            count += page;
            bytes += block(&mut out, &body)?;
            settle(false)?;
        }
    }
    bytes += block(&mut out, &[])?;
    bytes += block(&mut out, &count.to_le_bytes())?;
    let file = out.into_inner().map_err(|error| error.into_error())?;
    file.sync_all()?;
    settle(true)?;
    fs::rename(&temporary, path(root, position))?;
    sync_directory(root)?;
    Ok(bytes)
}

fn next_block(input: &mut impl Read) -> std::io::Result<Option<Bytes>> {
    let mut head = [0; 8];
    input.read_exact(&mut head)?;
    let (length, crc) = head.split_at(4);
    let length = u32::from_le_bytes(length.try_into().unwrap());
    let mut body = Vec::new();
    input.take(u64::from(length)).read_to_end(&mut body)?;
    let intact = body.len() == length as usize && crc == crc32c(&body).to_le_bytes();
    Ok(intact.then(|| body.into()))
}

/// Load the newest snapshot into empty tables.
pub(super) fn load(root: &Path, store: u64, tables: &Tables) -> Result<Loaded> {
    let _ = fs::remove_file(root.join("snapshot.new"));
    let Some((position, path)) = numbered(root, "checkpoint")?.pop() else {
        return Ok(Loaded::default());
    };
    let file = File::open(&path)?;
    let bytes = file.metadata()?.len();
    let mut input = BufReader::with_capacity(1 << 20, file);
    let mut offset = 0;
    let mut next = || -> Result<Bytes> {
        // A short file is damage as well.
        match next_block(&mut input) {
            Ok(Some(body)) => {
                offset += body.len() as u64 + 8;
                Ok(body)
            }
            _ => Err(corrupt(&path, offset)),
        }
    };
    let mut start = MAGIC.to_vec();
    start.extend_from_slice(&store.to_le_bytes());
    start.extend_from_slice(&position.to_le_bytes());
    let first = next()?;
    let epoch = match first.strip_prefix(&start[..]).map(<[u8; 8]>::try_from) {
        Some(Ok(epoch)) => u64::from_le_bytes(epoch),
        _ => return Err(corrupt(&path, 0)),
    };
    let mut count = 0_u64;
    loop {
        let mut body = next()?;
        if body.is_empty() {
            break;
        }
        while !body.is_empty() {
            let entry = entry(&mut body).ok_or_else(|| corrupt(&path, 0))?;
            let mut table = tables.write(tables.index(&entry.0));
            table.entries.insert(entry.0, entry.1);
            count += 1;
        }
    }
    if next()? != count.to_le_bytes()[..] {
        return Err(corrupt(&path, bytes));
    }
    // A key can be missing because of a removal that is not confirmed yet.
    for partition in 0..tables.partitions.len() {
        tables.write(partition).removed = position;
    }
    Ok(Loaded {
        position,
        epoch,
        bytes,
    })
}

fn entry(body: &mut Bytes) -> Option<(Key, Entry)> {
    let key = body.try_get_u16_le().ok()? as usize;
    let value = body.try_get_u32_le().ok()? as usize;
    let version = body.try_get_u64_le().ok()?;
    if body.len() < key + value {
        return None;
    }
    let key = Key::from(&*body.split_to(key));
    let value = Bytes::copy_from_slice(&body.split_to(value));
    Some((key, Entry { version, value }))
}
