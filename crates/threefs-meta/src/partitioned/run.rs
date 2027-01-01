//! Sorted files that never change, and a cache for their blocks.
//!
//! A run is a part of a file, and holds the last operation on each of its keys.
//! All integers are little endian, and offsets count from the start of the run.
//!
//! ```text
//! block   entries, u32 start of each entry, u32 count, u32 CRC32C
//! entry   u16 key length, u32 value length, u8 tag, u64 version, key, value
//! filter  Bloom filter over all keys, 10 bits for each, 7 probes
//! index   u16 key length, first key, u64 offset, u32 length, for each block
//! footer  magic, u64 entries, then offset, length and CRC32C of the filter and
//!         of the index, CRC32C of the footer
//! ```
//!
//! Filter and index stay in memory, which takes about 1% of the data.

use std::collections::{HashMap, VecDeque};
use std::fs::File;
use std::io::{BufWriter, Write as _};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use threefs_core::{Result, ThreeFsError, crc32c};

use super::log::corrupt;
use super::{Entry, Key, Write, invalid};

const MAGIC: &[u8; 8] = b"3FMRUN\0\x01";
const FOOTER: usize = 60;
/// Blocks are at least this large, except for the last one.
const BLOCK: usize = 8 << 10;
/// Bytes that a merge reads at once.
const STREAM: usize = 512 << 10;
const ENTRY: usize = 15;
const PROBES: u64 = 7;

const SET: u8 = 1;
const CLEAR: u8 = 2;
const MAX: u8 = 3;

/// Why a read has no result.
#[derive(Debug)]
pub(super) enum Stop {
    /// It needs the disk, and was not allowed to use it.
    Miss,
    Failed(ThreeFsError),
}

impl<E: Into<ThreeFsError>> From<E> for Stop {
    fn from(error: E) -> Self {
        Self::Failed(error.into())
    }
}

type Read<T> = std::result::Result<T, Stop>;

/// Part of the format.
fn hash(key: &[u8]) -> u64 {
    let mut state = key.len() as u64 ^ 0x9e37_79b9_7f4a_7c15;
    for part in key.chunks(8) {
        let mut word = [0; 8];
        word[..part.len()].copy_from_slice(part);
        state = (state ^ u64::from_le_bytes(word)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        state ^= state >> 29;
    }
    state = state.wrapping_mul(0x94d0_49bb_1331_11eb);
    state ^ state >> 32
}

/// The bits of a key in a filter with this many of them.
fn probes(key: &[u8], bits: u64) -> impl Iterator<Item = usize> {
    let first = hash(key);
    let step = first.rotate_left(32) | 1;
    (0..PROBES).map(move |i| (first.wrapping_add(i.wrapping_mul(step)) % bits) as usize)
}

fn u32_at(bytes: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(bytes[at..at + 4].try_into().expect("4 bytes"))
}

fn u64_at(bytes: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(bytes[at..at + 8].try_into().expect("8 bytes"))
}

/// One decoded block. Its bytes passed the checksum, and the entries are
/// inside.
struct Block {
    data: Bytes,
    count: usize,
}

struct Item<'a> {
    key: &'a [u8],
    tag: u8,
    version: u64,
    value: &'a [u8],
}

impl Item<'_> {
    fn entry(&self) -> Entry {
        // A slice would keep the whole block in memory.
        let value = || Bytes::copy_from_slice(self.value);
        Entry {
            version: self.version,
            write: match self.tag {
                SET => Write::Set(value()),
                MAX => Write::Max(value()),
                _ => Write::Clear,
            },
        }
    }
}

impl Block {
    fn parse(data: Bytes) -> Option<Self> {
        let body = data.len().checked_sub(8)?;
        if u32_at(&data, body + 4) != crc32c(&data[..body + 4]) {
            return None;
        }
        let count = u32_at(&data, body) as usize;
        let starts = body.checked_sub(count.checked_mul(4)?)?;
        let block = Self { data, count };
        let mut end = 0;
        for at in 0..count {
            let start = block.start(at);
            if start != end || start + ENTRY > starts {
                return None;
            }
            let (key, value) = block.lengths(start);
            end = start + ENTRY + key + value;
        }
        (end == starts && count > 0).then_some(block)
    }

    fn start(&self, at: usize) -> usize {
        u32_at(&self.data, self.data.len() - 8 - 4 * (self.count - at)) as usize
    }

    fn lengths(&self, start: usize) -> (usize, usize) {
        let key = u16::from_le_bytes([self.data[start], self.data[start + 1]]);
        (key.into(), u32_at(&self.data, start + 2) as usize)
    }

    fn item(&self, at: usize) -> Item<'_> {
        let start = self.start(at);
        let (key, value) = self.lengths(start);
        let body = &self.data[start + ENTRY..];
        Item {
            key: &body[..key],
            tag: self.data[start + 6],
            version: u64_at(&self.data, start + 7),
            value: &body[key..key + value],
        }
    }

    /// The first entry that is not before this key.
    fn seek(&self, key: &[u8]) -> usize {
        let (mut low, mut high) = (0, self.count);
        while low < high {
            let middle = usize::midpoint(low, high);
            if self.item(middle).key < key {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        low
    }
}

/// A file with one or more runs.
pub(super) struct RunFile {
    pub(super) id: u64,
    path: PathBuf,
    file: File,
}

impl RunFile {
    pub(super) fn open(path: &Path, id: u64) -> Result<Arc<Self>> {
        Ok(Arc::new(Self {
            id,
            path: path.to_owned(),
            file: File::open(path)?,
        }))
    }
}

pub(super) struct Run {
    /// Unique in this process.
    serial: u64,
    pub(super) file: Arc<RunFile>,
    pub(super) offset: u64,
    pub(super) length: u64,
    pub(super) entries: u64,
    filter: Bytes,
    index: Bytes,
    /// Start of each block's record in `index`.
    blocks: Vec<u32>,
}

impl Run {
    pub(super) fn open(file: Arc<RunFile>, offset: u64, length: u64) -> Result<Arc<Self>> {
        static SERIAL: AtomicU64 = AtomicU64::new(0);
        let bad = || corrupt(&file.path, offset);
        let end = length.checked_sub(FOOTER as u64).ok_or_else(bad)?;
        let read = |at: u64, length: u64| -> Result<Vec<u8>> {
            if at.checked_add(length).is_none_or(|last| last > end) {
                return Err(bad());
            }
            let mut bytes = vec![0; length as usize];
            file.file.read_exact_at(&mut bytes, offset + at)?;
            Ok(bytes)
        };
        let mut footer = [0; FOOTER];
        file.file.read_exact_at(&mut footer, offset + end)?;
        if footer[..8] != MAGIC[..] || u32_at(&footer, 56) != crc32c(&footer[..56]) {
            return Err(bad());
        }
        let section = |at: usize| -> Result<Bytes> {
            let bytes = read(u64_at(&footer, at), u64_at(&footer, at + 8))?;
            if crc32c(&bytes) != u32_at(&footer, at + 16) {
                return Err(bad());
            }
            Ok(bytes.into())
        };
        let (filter, index) = (section(16)?, section(36)?);
        let mut blocks = Vec::new();
        let mut at = 0;
        while at < index.len() {
            blocks.push(u32::try_from(at).map_err(|_| bad())?);
            let key = index.get(at..at + 2).ok_or_else(bad)?;
            at += 2 + usize::from(u16::from_le_bytes([key[0], key[1]])) + 12;
        }
        if at != index.len() || blocks.is_empty() || filter.is_empty() {
            return Err(bad());
        }
        Ok(Arc::new(Self {
            serial: SERIAL.fetch_add(1, Ordering::Relaxed),
            offset,
            length,
            entries: u64_at(&footer, 8),
            filter,
            index,
            blocks,
            file,
        }))
    }

    /// First key, offset and length of a block.
    fn block(&self, number: usize) -> (&[u8], u64, usize) {
        let at = self.blocks[number] as usize;
        let key = usize::from(u16::from_le_bytes([self.index[at], self.index[at + 1]]));
        let rest = at + 2 + key;
        let length = u32_at(&self.index, rest + 8) as usize;
        (&self.index[at + 2..rest], u64_at(&self.index, rest), length)
    }

    /// The only block that can contain this key.
    fn find(&self, key: &[u8]) -> Option<usize> {
        let (mut low, mut high) = (0, self.blocks.len());
        while low < high {
            let middle = usize::midpoint(low, high);
            if self.block(middle).0 <= key {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        low.checked_sub(1)
    }

    fn can_have(&self, key: &[u8]) -> bool {
        let bits = self.filter.len() as u64 * 8;
        probes(key, bits).all(|bit| self.filter[bit / 8] >> (bit % 8) & 1 == 1)
    }

    fn damaged(&self, offset: u64) -> ThreeFsError {
        corrupt(&self.file.path, self.offset + offset)
    }

    fn load(&self, number: usize, source: Source<'_>) -> Read<Arc<Block>> {
        let Source { cache, disk } = source;
        let key = (self.serial, number as u32);
        if let Some(block) = cache.get(key) {
            return Ok(block);
        }
        let (_, offset, length) = self.block(number);
        let mut data = vec![0; length];
        let (file, at) = (&self.file.file, self.offset + offset);
        if !read_cached(file, &mut data, at) {
            if !disk {
                return Err(Stop::Miss);
            }
            file.read_exact_at(&mut data, at)?;
        }
        let block = Block::parse(data.into()).ok_or_else(|| self.damaged(offset))?;
        let block = Arc::new(block);
        cache.insert(key, Arc::clone(&block));
        Ok(block)
    }

    fn get(&self, key: &[u8], source: Source<'_>) -> Read<Option<Entry>> {
        if !self.can_have(key) {
            return Ok(None);
        }
        let Some(number) = self.find(key) else {
            return Ok(None);
        };
        let block = self.load(number, source)?;
        let at = block.seek(key);
        let found = (at < block.count).then(|| block.item(at));
        Ok(found
            .filter(|item| item.key == key)
            .map(|item| item.entry()))
    }

    /// Bytes of the file, for a copy elsewhere.
    pub(super) fn read_at(&self, data: &mut [u8], offset: u64) -> Result<()> {
        Ok(self.file.file.read_exact_at(data, self.offset + offset)?)
    }
}

/// Read what the kernel has in memory, without waiting for a disk. A miss
/// starts to fetch it. Using another thread for a read takes several times as
/// long as this.
#[cfg(target_os = "linux")]
fn read_cached(file: &File, data: &mut [u8], offset: u64) -> bool {
    use rustix::io::{ReadWriteFlags, preadv2};
    let length = data.len();
    let parts = &mut [std::io::IoSliceMut::new(data)];
    preadv2(file, parts, offset, ReadWriteFlags::NOWAIT).is_ok_and(|read| read == length)
}

#[cfg(not(target_os = "linux"))]
fn read_cached(_: &File, _: &mut [u8], _: u64) -> bool {
    false
}

/// Where a read may look.
#[derive(Clone, Copy)]
pub(super) struct Source<'a> {
    pub(super) cache: &'a Cache,
    /// Allowed to wait for it.
    pub(super) disk: bool,
}

/// What the runs say about a key. The newest run comes first.
pub(super) fn get(runs: &[Arc<Run>], key: &[u8], source: Source<'_>) -> Read<Option<Entry>> {
    let mut found: Option<Entry> = None;
    for run in runs {
        if matches!(&found, Some(entry) if !matches!(entry.write, Write::Max(_))) {
            break;
        }
        if let Some(older) = run.get(key, source)? {
            found = Some(match found {
                Some(newer) => newer.onto(Some(older)),
                None => older,
            });
        }
    }
    Ok(found.and_then(Entry::resolved))
}

/// Iterates over one run.
struct Cursor {
    run: Arc<Run>,
    number: usize,
    at: usize,
    block: Option<Arc<Block>>,
    /// Blocks behind this one, when reading ahead.
    ahead: VecDeque<Arc<Block>>,
}

impl Cursor {
    fn fill(&mut self, source: Option<Source<'_>>) -> Read<()> {
        while self.block.as_ref().is_none_or(|b| self.at >= b.count) {
            if self.block.take().is_some() {
                self.number += 1;
                self.at = 0;
            }
            if self.number >= self.run.blocks.len() {
                return Ok(());
            }
            self.block = Some(match source {
                Some(source) => self.run.load(self.number, source)?,
                None => self.stream()?,
            });
        }
        Ok(())
    }

    fn stream(&mut self) -> Read<Arc<Block>> {
        if self.ahead.is_empty() {
            let (_, start, first) = self.run.block(self.number);
            let mut parts = vec![first];
            let mut total = first;
            for number in self.number + 1..self.run.blocks.len() {
                let length = self.run.block(number).2;
                if total + length > STREAM {
                    break;
                }
                parts.push(length);
                total += length;
            }
            let mut data = vec![0; total];
            self.run.read_at(&mut data, start)?;
            let mut data = Bytes::from(data);
            for length in parts {
                let block = Block::parse(data.split_to(length));
                let block = block.ok_or_else(|| self.run.damaged(start))?;
                self.ahead.push_back(Arc::new(block));
            }
        }
        Ok(self.ahead.pop_front().expect("read at least one"))
    }

    fn item(&self) -> Option<Item<'_>> {
        Some(self.block.as_ref()?.item(self.at))
    }
}

/// Several runs as one, in key order.
pub(super) struct Merge<'a> {
    /// The newest comes first.
    cursors: Vec<Cursor>,
    /// Without one, this reads whole runs past the cache.
    source: Option<Source<'a>>,
    /// There is nothing older than these runs.
    complete: bool,
}

impl<'a> Merge<'a> {
    /// What is visible from `begin` on, all with a value.
    pub(super) fn visible(runs: &[Arc<Run>], begin: &[u8], source: Source<'a>) -> Read<Self> {
        let mut cursors = Vec::with_capacity(runs.len());
        for run in runs {
            let number = run.find(begin).unwrap_or(0);
            let block = run.load(number, source)?;
            cursors.push(Cursor {
                run: Arc::clone(run),
                number,
                at: block.seek(begin),
                block: Some(block),
                ahead: VecDeque::new(),
            });
        }
        Ok(Self {
            cursors,
            source: Some(source),
            complete: true,
        })
    }

    /// All entries. Without `complete`, this includes removals.
    pub(super) fn all(runs: &[Arc<Run>], complete: bool) -> Self {
        let cursors = runs.iter().map(|run| Cursor {
            run: Arc::clone(run),
            number: 0,
            at: 0,
            block: None,
            ahead: VecDeque::new(),
        });
        Self {
            cursors: cursors.collect(),
            source: None,
            complete,
        }
    }

    pub(super) fn next(&mut self) -> Read<Option<(Key, Entry)>> {
        loop {
            for cursor in &mut self.cursors {
                cursor.fill(self.source)?;
            }
            let keys = self.cursors.iter().filter_map(Cursor::item);
            let Some(key) = keys.map(|item| item.key).min().map(Key::from) else {
                return Ok(None);
            };
            let mut found: Option<Entry> = None;
            for cursor in &mut self.cursors {
                let Some(item) = cursor.item().filter(|item| *item.key == *key) else {
                    continue;
                };
                found = Some(match found {
                    None => item.entry(),
                    Some(newer) if matches!(newer.write, Write::Max(_)) => {
                        newer.onto(Some(item.entry()))
                    }
                    Some(newer) => newer,
                });
                cursor.at += 1;
            }
            let found = found.expect("one cursor has this key");
            let entry = if self.complete {
                found.resolved()
            } else {
                Some(found)
            };
            if let Some(entry) = entry {
                return Ok(Some((key, entry)));
            }
        }
    }
}

/// Writes one run to a new file. Keys have to arrive in order, each once.
pub(super) struct Writer {
    path: PathBuf,
    out: BufWriter<File>,
    offset: u64,
    block: Vec<u8>,
    starts: Vec<u32>,
    first: Vec<u8>,
    index: Vec<u8>,
    filter: Vec<u8>,
    pub(super) entries: u64,
}

impl Writer {
    /// More than `expected` entries make the filter less useful.
    pub(super) fn create(path: &Path, expected: u64) -> Result<Self> {
        let file = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)?;
        let filter = (expected.max(8) * 10).div_ceil(8);
        let filter = usize::try_from(filter).map_err(|_| invalid("too many entries in a run"))?;
        Ok(Self {
            path: path.to_owned(),
            out: BufWriter::with_capacity(1 << 20, file),
            offset: 0,
            block: Vec::new(),
            starts: Vec::new(),
            first: Vec::new(),
            index: Vec::new(),
            filter: vec![0; filter],
            entries: 0,
        })
    }

    pub(super) fn add(&mut self, key: &[u8], entry: &Entry) -> Result<()> {
        let (tag, value): (u8, &[u8]) = match &entry.write {
            Write::Set(value) => (SET, value),
            Write::Clear => (CLEAR, &[]),
            Write::Max(value) => (MAX, value),
        };
        if self.starts.is_empty() {
            self.first.clear();
            self.first.extend_from_slice(key);
        }
        self.starts.push(self.block.len() as u32);
        self.block
            .extend_from_slice(&(key.len() as u16).to_le_bytes());
        self.block
            .extend_from_slice(&(value.len() as u32).to_le_bytes());
        self.block.push(tag);
        self.block.extend_from_slice(&entry.version.to_le_bytes());
        self.block.extend_from_slice(key);
        self.block.extend_from_slice(value);
        for bit in probes(key, self.filter.len() as u64 * 8) {
            self.filter[bit / 8] |= 1 << (bit % 8);
        }
        self.entries += 1;
        if self.block.len() >= BLOCK {
            self.close_block()?;
        }
        Ok(())
    }

    fn close_block(&mut self) -> Result<()> {
        if self.starts.is_empty() {
            return Ok(());
        }
        for start in &self.starts {
            self.block.extend_from_slice(&start.to_le_bytes());
        }
        self.block
            .extend_from_slice(&(self.starts.len() as u32).to_le_bytes());
        let crc = crc32c(&self.block);
        self.block.extend_from_slice(&crc.to_le_bytes());
        self.index
            .extend_from_slice(&(self.first.len() as u16).to_le_bytes());
        self.index.extend_from_slice(&self.first);
        self.index.extend_from_slice(&self.offset.to_le_bytes());
        self.index
            .extend_from_slice(&(self.block.len() as u32).to_le_bytes());
        self.out.write_all(&self.block)?;
        self.offset += self.block.len() as u64;
        self.block.clear();
        self.starts.clear();
        Ok(())
    }

    /// Returns once the run is on disk. Needs at least one entry. The name of
    /// the file is not durable yet.
    pub(super) fn finish(mut self, id: u64) -> Result<Arc<Run>> {
        self.close_block()?;
        let mut footer = MAGIC.to_vec();
        footer.extend_from_slice(&self.entries.to_le_bytes());
        for section in [&self.filter, &self.index] {
            footer.extend_from_slice(&self.offset.to_le_bytes());
            footer.extend_from_slice(&(section.len() as u64).to_le_bytes());
            footer.extend_from_slice(&crc32c(section).to_le_bytes());
            self.out.write_all(section)?;
            self.offset += section.len() as u64;
        }
        footer.extend_from_slice(&crc32c(&footer).to_le_bytes());
        self.out.write_all(&footer)?;
        let file = self.out.into_inner().map_err(|error| error.into_error())?;
        file.sync_all()?;
        let length = self.offset + footer.len() as u64;
        let file = RunFile {
            id,
            path: self.path,
            file,
        };
        Run::open(Arc::new(file), 0, length)
    }
}

type BlockKey = (u64, u32);

#[derive(Default)]
struct Shard {
    blocks: HashMap<BlockKey, (Arc<Block>, bool)>,
    order: VecDeque<BlockKey>,
    bytes: usize,
}

/// Recently used blocks. A block that was used again since the last look gets
/// a second chance.
pub(super) struct Cache {
    shards: [Mutex<Shard>; 16],
    capacity: AtomicUsize,
}

/// What a cached block takes on top of its data.
const OVERHEAD: usize = 160;

impl Cache {
    pub(super) fn new() -> Self {
        Self {
            shards: Default::default(),
            capacity: AtomicUsize::new(0),
        }
    }

    /// The caches shrinks as it is used.
    pub(super) fn resize(&self, bytes: u64) {
        let bytes = usize::try_from(bytes).unwrap_or(usize::MAX);
        self.capacity
            .store(bytes / self.shards.len(), Ordering::Relaxed);
    }

    fn shard(&self, key: BlockKey) -> &Mutex<Shard> {
        let mixed = (key.0 ^ u64::from(key.1)).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        &self.shards[(mixed >> 60) as usize]
    }

    fn get(&self, key: BlockKey) -> Option<Arc<Block>> {
        let mut shard = self.shard(key).lock().expect("cache lock");
        let (block, used) = shard.blocks.get_mut(&key)?;
        *used = true;
        Some(Arc::clone(block))
    }

    fn insert(&self, key: BlockKey, block: Arc<Block>) {
        let capacity = self.capacity.load(Ordering::Relaxed);
        let mut shard = self.shard(key).lock().expect("cache lock");
        let size = block.data.len() + OVERHEAD;
        if shard.blocks.insert(key, (block, false)).is_some() {
            return;
        }
        shard.order.push_back(key);
        shard.bytes += size;
        while shard.bytes > capacity && shard.order.len() > 1 {
            let oldest = shard.order.pop_front().expect("not empty");
            let (block, used) = shard.blocks.get_mut(&oldest).expect("block is listed");
            if std::mem::take(used) {
                shard.order.push_back(oldest);
            } else {
                let size = block.data.len() + OVERHEAD;
                shard.blocks.remove(&oldest);
                shard.bytes -= size;
            }
        }
    }
}
