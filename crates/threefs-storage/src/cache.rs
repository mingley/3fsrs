//! Verified images of extents this replica has read or written, keyed by the
//! exact chunk handle. A staged image can be present before its commit. No
//! reader can name it until the engine publishes that handle.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use bytes::Bytes;
use threefs_chunk::{BlockSums, Chunk};
use threefs_core::{ChunkId, ChunkVer, Result, StatusCode, ThreeFsError, crc32c};
use threefs_proto::RawPayload;

use crate::faults;
use crate::list::EntryState;
use crate::value::{self, Content};
use crate::wire::{self, Image, Patch, Sums};

// At most 64 MiB of charged memory per replica. A full-size image takes a
// small part of one shard. The charge per entry also bounds the entry count.
const SHARDS: usize = 4;
const SHARD_BYTES: usize = 16 << 20;
const ENTRY_BYTES: usize = 512;
/// The largest image to retain on every write, and the most bytes an async
/// worker copies to answer a request in place. Fits a 64 KiB value with a
/// full receipt table. Retaining larger written images on all replicas cost
/// more in cold memory than it saved for overwrites.
pub(crate) const INLINE_BYTES: usize = 80 << 10;

/// An image and, after its first read, the complete reply that carries it.
/// Both share one allocation. The reply also retains its wire CRC.
#[derive(Clone)]
pub(crate) struct Cached {
    pub(crate) image: Image,
    reply: Option<RawPayload>,
    /// The CRC32C of the value alone, once somebody has read all of it.
    sum: Arc<OnceLock<u32>>,
}

impl Cached {
    pub(crate) fn encoded(image: &Image) -> Result<Self> {
        let (reply, image) = wire::read_reply(image)?;
        Ok(Self {
            image,
            reply: Some(reply),
            sum: Arc::default(),
        })
    }

    pub(crate) fn plain(image: Image) -> Self {
        Self {
            image,
            reply: None,
            sum: Arc::default(),
        }
    }

    /// `data` is the whole value of this image.
    pub(crate) fn sum(&self, data: &[u8]) -> u32 {
        *self.sum.get_or_init(|| crc32c(data))
    }

    pub(crate) fn into_reply(self) -> Option<RawPayload> {
        self.reply
    }

    /// Whether answering a read needs neither disk access nor a large copy.
    pub(crate) fn is_cheap(&self) -> bool {
        self.reply.is_some() || self.image.bytes.len() <= INLINE_BYTES
    }
}

pub(crate) enum Resident {
    Full(Cached),
    /// Only the header and receipts of a large written image. Enough to
    /// prepare the next full overwrite.
    Prefix(Image),
}

/// Up to 128 MiB of block checksums per replica. For chunks of 512 KiB, that
/// covers about 120 GB.
const TABLE_SHARD_BYTES: usize = 32 << 20;
/// Surveys read images up to this size whole. Then reading less saves little.
pub(crate) const SURVEY_BYTES: usize = 16 << 10;
/// What the maps need for one table.
const TABLE_ENTRY_BYTES: usize = 256;
/// Partial reads of a chunk before the whole of it is worth loading, because
/// it seems to be a popular one.
const POPULAR: u32 = 16;

/// How to read parts of a large live value without the rest.
pub(crate) struct Table {
    sums: BlockSums,
    /// Where the value starts in the image, and its length.
    data: usize,
    len: usize,
    reads: AtomicU32,
}

/// Verified bytes of a live value that cover all that was asked for.
pub(crate) struct Part {
    pub version: ChunkVer,
    /// Length of the whole value.
    pub len: usize,
    /// Position of `bytes` in the value.
    pub start: usize,
    pub bytes: Bytes,
}

impl Table {
    /// How to read parts of this image, if it is a large live value.
    fn of(image: &Image, sums: impl FnOnce(&[u8]) -> Option<BlockSums>) -> Option<Self> {
        if image.bytes.len() <= INLINE_BYTES {
            return None;
        }
        let prefix = value::covered_prefix(image, u32::MAX).ok()??;
        Some(Self {
            sums: sums(&image.bytes)?,
            data: prefix.bytes.len(),
            len: image.bytes.len() - prefix.bytes.len(),
            reads: AtomicU32::new(0),
        })
    }

    /// `None` if a whole read is the better choice for this range of the
    /// value.
    fn span(&self, range: &Range<usize>) -> Option<Range<usize>> {
        let (start, end) = (range.start.min(self.len), range.end.min(self.len));
        (2 * (end - start) <= self.len).then(|| self.data + start..self.data + end)
    }

    /// The table and the start of the image after a patch.
    fn patched(&self, patch: &Patch) -> Option<Self> {
        let sums = self.sums.replace(patch.len, &patch.sums.blocks).ok()?;
        Some(Self {
            sums,
            data: self.data,
            len: patch.len as usize - self.data,
            reads: AtomicU32::new(self.reads.load(Ordering::Relaxed)),
        })
    }

    fn part(&self, chunk: &Chunk, (at, bytes): (usize, Vec<u8>)) -> Part {
        // The first block starts with the header and the receipts.
        let skip = self.data.saturating_sub(at);
        let bytes = Bytes::from(bytes);
        Part {
            version: chunk.meta().version,
            len: self.len,
            start: at.saturating_sub(self.data),
            bytes: bytes.slice(skip.min(bytes.len())..),
        }
    }

    pub(crate) async fn read_direct(
        &self,
        chunk: &Arc<Chunk>,
        range: &Range<usize>,
    ) -> Option<Part> {
        let span = self.span(range)?;
        faults::read(chunk).ok()?;
        let read = chunk.read_blocks_direct(&self.sums, span).await?;
        Some(self.part(chunk, read))
    }
}

/// What to keep in memory of an image that was just written.
pub(crate) struct Retained {
    value: Option<Resident>,
    table: Option<Table>,
}

impl Retained {
    pub(crate) fn of(image: &Image, sums: impl FnOnce(&[u8]) -> Option<BlockSums>) -> Self {
        // Copy out of the receive buffer. Even a small slice would retain
        // the whole block. The write already succeeded, so an image that
        // cannot be cached is no error.
        let value = if image.bytes.len() <= INLINE_BYTES {
            Cached::encoded(image).map(Resident::Full).ok()
        } else {
            value::covered_prefix(image, u32::MAX)
                .ok()
                .flatten()
                .map(|prefix| {
                    Resident::Prefix(Image {
                        version: prefix.version,
                        bytes: Bytes::copy_from_slice(&prefix.bytes),
                    })
                })
        };
        Self {
            value,
            table: Table::of(image, sums),
        }
    }
}

struct Entry<V> {
    identity: Weak<Chunk>,
    value: V,
    charge: usize,
    used: u64,
}

struct Shard<V> {
    entries: BTreeMap<ChunkId, Entry<V>>,
    /// Least recently used first.
    order: BTreeMap<u64, ChunkId>,
    charged: usize,
    clock: u64,
}

impl<V> Default for Shard<V> {
    fn default() -> Self {
        Self {
            entries: BTreeMap::new(),
            order: BTreeMap::new(),
            charged: 0,
            clock: 0,
        }
    }
}

impl<V> Shard<V> {
    /// Look up this exact handle and mark it as recently used.
    fn touch(&mut self, chunk: &Arc<Chunk>) -> Option<&V> {
        let entry = self.entries.get_mut(&chunk.meta().id)?;
        if !std::ptr::eq(entry.identity.as_ptr(), Arc::as_ptr(chunk)) {
            return None;
        }
        self.clock += 1;
        let id = self.order.remove(&entry.used)?;
        entry.used = self.clock;
        self.order.insert(entry.used, id);
        Some(&entry.value)
    }

    fn peek(&self, chunk: &Arc<Chunk>) -> Option<&V> {
        let entry = self.entries.get(&chunk.meta().id)?;
        std::ptr::eq(entry.identity.as_ptr(), Arc::as_ptr(chunk)).then_some(&entry.value)
    }

    /// Returns what had to go. Drop it after releasing the shard.
    fn insert(
        &mut self,
        chunk: &Arc<Chunk>,
        value: V,
        charge: usize,
        limit: usize,
    ) -> Vec<Entry<V>> {
        let id = &chunk.meta().id;
        let mut evicted = Vec::from_iter(self.remove(id));
        while self.charged + charge > limit {
            let (_, oldest) = self.order.pop_first().expect("charged entries");
            evicted.extend(self.remove(&oldest));
        }
        self.clock += 1;
        self.charged += charge;
        self.order.insert(self.clock, id.clone());
        let entry = Entry {
            identity: Arc::downgrade(chunk),
            value,
            charge,
            used: self.clock,
        };
        self.entries.insert(id.clone(), entry);
        evicted
    }

    fn remove(&mut self, id: &ChunkId) -> Option<Entry<V>> {
        let entry = self.entries.remove(id)?;
        self.order.remove(&entry.used);
        self.charged -= entry.charge;
        Some(entry)
    }
}

/// Read the bytes of a chunk. An error of the disk means the same as a wrong
/// checksum, namely that this replica lost these bytes. So both are a
/// `ChecksumMismatch`, and whoever sees one looks for another copy.
pub(crate) fn fetch(chunk: &Chunk) -> Result<Vec<u8>> {
    let read = faults::read(chunk).and_then(|()| chunk.read());
    read.map_err(unreadable)
}

fn unreadable(error: ThreeFsError) -> ThreeFsError {
    match error.code() {
        StatusCode::ChecksumMismatch => error,
        _ => ThreeFsError::new(
            StatusCode::ChecksumMismatch,
            format!("unreadable chunk: {}", error.message()),
        ),
    }
}

/// Read an image from disk. Damage is always a `ChecksumMismatch`, whether the
/// bytes cannot be read, fail their checksum or are no valid image. Nothing
/// else is. Only the result of this function may enter the cache.
pub(crate) fn load(chunk: &Chunk) -> Result<Image> {
    let image = Image {
        version: chunk.meta().version,
        bytes: Bytes::from(fetch(chunk)?),
    };
    value::check(&image)?;
    Ok(image)
}

/// `None` for a damaged image. Any other failure says nothing about it and
/// remains an error.
pub(crate) fn intact<T>(loaded: Result<T>) -> Result<Option<T>> {
    match loaded {
        Err(error) if error.code() == StatusCode::ChecksumMismatch => Ok(None),
        other => other.map(Some),
    }
}

#[derive(Default)]
pub(crate) struct HotChunkCache {
    images: [Mutex<Shard<Resident>>; SHARDS],
    tables: [Mutex<Shard<Arc<Table>>>; SHARDS],
}

fn shard_of(id: &ChunkId) -> usize {
    crc32c(id.as_bytes()) as usize % SHARDS
}

impl HotChunkCache {
    fn shard(&self, id: &ChunkId) -> &Mutex<Shard<Resident>> {
        &self.images[shard_of(id)]
    }

    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.images
            .iter()
            .all(|s| s.lock().unwrap().entries.is_empty())
            && self
                .tables
                .iter()
                .all(|s| s.lock().unwrap().entries.is_empty())
    }

    #[cfg(test)]
    pub(crate) fn forget_images(&self) {
        for shard in &self.images {
            *shard.lock().unwrap() = Shard::default();
        }
    }

    pub(crate) fn clear(&self) {
        for shard in &self.images {
            *shard.lock().unwrap() = Shard::default();
        }
        for shard in &self.tables {
            *shard.lock().unwrap() = Shard::default();
        }
    }

    /// Remember how to read parts of this image, if it is a large live value.
    fn learn(&self, chunk: &Arc<Chunk>, image: &Image) {
        if let Some(table) = Table::of(image, |bytes| chunk.block_sums(bytes)) {
            self.add_table(chunk, table);
        }
    }

    /// The table belongs to this handle, whether or not it is committed.
    fn add_table(&self, chunk: &Arc<Chunk>, table: Table) {
        let id = &chunk.meta().id;
        let charge = table.sums.size() + id.as_bytes().len() + TABLE_ENTRY_BYTES;
        let mut shard = self.tables[shard_of(id)].lock().unwrap();
        let evicted = shard.insert(chunk, Arc::new(table), charge, TABLE_SHARD_BYTES);
        drop(shard);
        drop(evicted);
    }

    /// The header and receipts of a large live value. `None` if it is not one,
    /// or if finding out takes a read of the whole image.
    pub(crate) fn outline(&self, chunk: &Arc<Chunk>) -> Option<Image> {
        if chunk.meta().len as usize <= INLINE_BYTES {
            return None;
        }
        self.covered(chunk, u32::MAX)
    }

    /// Like [`Self::outline`], from the start of the image on disk if its table is
    /// known.
    pub(crate) fn load_outline(&self, chunk: &Arc<Chunk>) -> Option<Image> {
        let table = self.known_table(chunk)?;
        faults::read(chunk).ok()?;
        let (_, start) = chunk.read_blocks(&table.sums, 0..table.data).ok()?;
        let prefix = Image {
            version: chunk.meta().version,
            bytes: Bytes::copy_from_slice(&start[..table.data]),
        };
        self.insert(chunk, Resident::Prefix(prefix.clone()));
        Some(prefix)
    }

    fn known_table(&self, chunk: &Arc<Chunk>) -> Option<Arc<Table>> {
        let mut shard = self.tables[shard_of(&chunk.meta().id)].lock().unwrap();
        shard.touch(chunk).cloned()
    }

    /// What a patch of this chunk leads to. Reads only the blocks that change if
    /// the table is known. Damage there is a `ChecksumMismatch`.
    pub(crate) fn resolve(&self, chunk: &Arc<Chunk>, patch: &Patch) -> Result<Option<Sums>> {
        let mut table = self.known_table(chunk);
        if table.is_none() {
            self.learn(chunk, &load(chunk)?);
            table = self.known_table(chunk);
        }
        let Some(table) = table else {
            return Ok(None);
        };
        let new = faults::read(chunk)
            .and_then(|()| chunk.patched_sums(&table.sums, &patch.slices()))
            .map_err(unreadable)?;
        Ok(Some(Sums {
            checksum: new.checksum(),
            blocks: new.changes_since(&table.sums),
        }))
    }

    /// What to keep in memory of a chunk that a patch of `old` makes.
    pub(crate) fn patched(&self, old: &Arc<Chunk>, patch: &Patch) -> Retained {
        let prefix = self.outline(old).map(|old| {
            let mut bytes = Vec::from(old.bytes);
            for (at, data) in &patch.changes {
                let at = *at as usize;
                // A range lies either in the header or in the value.
                if let Some(part) = bytes.get_mut(at..at + data.len()) {
                    part.copy_from_slice(data);
                }
            }
            Resident::Prefix(Image {
                version: patch.version,
                bytes: bytes.into(),
            })
        });
        Retained {
            value: prefix,
            table: self.known_table(old).and_then(|t| t.patched(patch)),
        }
    }

    /// For one partial read. `None` if the chunk should be read whole.
    pub(crate) fn table(&self, chunk: &Arc<Chunk>) -> Option<Arc<Table>> {
        let mut shard = self.tables[shard_of(&chunk.meta().id)].lock().unwrap();
        let table = shard.touch(chunk)?;
        let popular = table.reads.fetch_add(1, Ordering::Relaxed) % POPULAR == POPULAR - 1;
        (!popular).then(|| Arc::clone(table))
    }

    /// Read a part of a value from disk without the rest. Declines with `None`
    /// also on damage. A whole read then decides what that means.
    pub(crate) fn read_part(&self, chunk: &Arc<Chunk>, range: &Range<usize>) -> Option<Part> {
        let table = self.table(chunk)?;
        faults::read(chunk).ok()?;
        let read = chunk.read_blocks(&table.sums, table.span(range)?).ok()?;
        Some(table.part(chunk, read))
    }

    fn touch<T>(&self, chunk: &Arc<Chunk>, op: impl FnOnce(&Resident) -> Option<T>) -> Option<T> {
        let mut shard = self.shard(&chunk.meta().id).lock().unwrap();
        op(shard.touch(chunk)?)
    }

    pub(crate) fn hit(&self, chunk: &Arc<Chunk>) -> Option<Cached> {
        self.touch(chunk, |value| match value {
            Resident::Full(cached) => Some(cached.clone()),
            Resident::Prefix(_) => None,
        })
    }

    /// The receipts of a value that a write of `len` bytes fully replaces.
    pub(crate) fn covered(&self, chunk: &Arc<Chunk>, len: u32) -> Option<Image> {
        self.touch(chunk, |value| match value {
            Resident::Full(cached) => value::covered_prefix(&cached.image, len).ok().flatten(),
            Resident::Prefix(prefix) => value::is_covered(prefix, len).then(|| prefix.clone()),
        })
    }

    /// Describe a resident chunk without marking it as recently used, so that
    /// a listing does not displace the working set.
    pub(crate) fn peek(&self, chunk: &Arc<Chunk>) -> Option<Result<EntryState>> {
        let id = &chunk.meta().id;
        let image = self.shard(id).lock().unwrap();
        if let Some(value) = image.peek(chunk) {
            return Some(match value {
                Resident::Full(cached) => value::describe(&cached.image, true),
                Resident::Prefix(prefix) => value::describe(prefix, false),
            });
        }
        drop(image);
        let tables = self.tables[shard_of(id)].lock().unwrap();
        let table = tables.peek(chunk)?;
        Some(Ok(EntryState::Live(table.len as u32)))
    }

    /// Like [`Self::peek`], with the first `len` bytes of a live value. Reads and
    /// checks a small image whole, but only the start of a large one, so that a
    /// survey costs the same for any size. The start is checked if its table is
    /// known. Adds what it reads to `loaded`, and never retains it.
    ///
    /// Tombstones and descriptors are small images, unless they have a very long
    /// table of receipts. Those are read whole, as is anything whose header does
    /// not agree with the size in the engine's index.
    pub(crate) fn survey(
        &self,
        chunk: &Arc<Chunk>,
        len: usize,
        loaded: &mut usize,
    ) -> Result<(EntryState, Bytes)> {
        let id = &chunk.meta().id;
        let total = chunk.meta().len as usize;
        let resident = {
            let shard = self.shard(id).lock().unwrap();
            match shard.peek(chunk) {
                Some(Resident::Full(cached)) => Some(cached.image.clone()),
                _ => None,
            }
        };
        if resident.is_none() && total > SURVEY_BYTES {
            let table = self.tables[shard_of(id)].lock().unwrap();
            let table = table.peek(chunk).cloned();
            if let Some(table) = table {
                let part = table.data..table.data + len.min(table.len);
                if let Ok(read) = chunk.read_blocks(&table.sums, part) {
                    *loaded += read.1.len();
                    let bytes = table.part(chunk, read).bytes;
                    let bytes = Bytes::copy_from_slice(&bytes[..len.min(table.len)]);
                    return Ok((EntryState::Live(table.len as u32), bytes));
                }
            } else if let Some((value, start)) = Self::start(chunk, len, loaded)? {
                return Ok((EntryState::Live(value as u32), start));
            }
        }
        let image = match resident {
            Some(image) => image,
            None => {
                *loaded += total;
                match intact(load(chunk))? {
                    Some(image) => image,
                    None => return Ok((EntryState::Damaged, Bytes::new())),
                }
            }
        };
        let start = match value::open(&image)?.content {
            Content::Data(data) => Bytes::copy_from_slice(&data[..len.min(data.len())]),
            _ => Bytes::new(),
        };
        Ok((value::describe(&image, true)?, start))
    }

    /// The length and start of a large live value, unverified.
    fn start(chunk: &Chunk, len: usize, loaded: &mut usize) -> Result<Option<(usize, Bytes)>> {
        let total = chunk.meta().len as usize;
        // Most images have no receipts. Otherwise the value starts later.
        let mut most = value::HEADER_LEN + len;
        for _ in 0..2 {
            // The caller then reads all of it and decides what an error means.
            let read = faults::read(chunk).and_then(|()| chunk.read_start(most));
            let Ok(start) = read.map(|start| Bytes::from(start.0)) else {
                return Ok(None);
            };
            *loaded += start.len();
            let Some((at, value)) = value::locate(&start, total) else {
                return Ok(None);
            };
            let end = at + len.min(value);
            if end <= start.len() {
                return Ok(Some((value, start.slice(at..end))));
            }
            most = end;
        }
        // The image is immutable, so only a failing disk changes its mind.
        Ok(None)
    }

    /// Callers hold the key lock and pass the bytes of exactly this chunk.
    fn insert(&self, chunk: &Arc<Chunk>, value: Resident) {
        let retained = match &value {
            Resident::Full(cached) => cached.image.bytes.len(),
            Resident::Prefix(prefix) => prefix.bytes.len(),
        };
        let id = &chunk.meta().id;
        let charge = retained + id.as_bytes().len() + ENTRY_BYTES;
        if charge > SHARD_BYTES {
            return;
        }
        let mut shard = self.shard(id).lock().unwrap();
        let evicted = shard.insert(chunk, value, charge, SHARD_BYTES);
        // Free large buffers after releasing the shard.
        drop(shard);
        drop(evicted);
    }

    /// Remember the bytes just persisted as `chunk`. The RPC layer checked
    /// them on arrival and the engine derived the extent CRC from them.
    pub(crate) fn written(&self, chunk: &Arc<Chunk>, image: &Image) {
        self.remember(chunk, Retained::of(image, |bytes| chunk.block_sums(bytes)));
    }

    /// Like [`Self::written`], for a chunk whose bytes are gone by now.
    pub(crate) fn remember(&self, chunk: &Arc<Chunk>, retained: Retained) {
        if let Some(table) = retained.table {
            self.add_table(chunk, table);
        }
        let value = retained.value;
        if let Some(value) = value {
            self.insert(chunk, value);
        }
    }

    pub(crate) fn read(&self, chunk: &Arc<Chunk>) -> Result<Image> {
        if let Some(hit) = self.hit(chunk) {
            return Ok(hit.image);
        }
        let image = load(chunk)?;
        self.learn(chunk, &image);
        let value = Cached::plain(image.clone());
        self.insert(chunk, Resident::Full(value));
        Ok(image)
    }

    /// Encode at most once per cached image. Later hits share the frame.
    pub(crate) fn reply(&self, chunk: &Arc<Chunk>, hit: Option<Cached>) -> Result<RawPayload> {
        let image = match hit {
            Some(Cached {
                reply: Some(reply), ..
            }) => return Ok(reply),
            Some(hit) => hit.image,
            None => {
                let image = load(chunk)?;
                self.learn(chunk, &image);
                image
            }
        };
        let value = Cached::encoded(&image)?;
        let reply = value.reply.clone().expect("encoded above");
        self.insert(chunk, Resident::Full(value));
        Ok(reply)
    }

    /// Retain an image that was read without the key lock. The caller now holds
    /// it and has checked that `chunk` is still the committed one.
    pub(crate) fn loaded(&self, chunk: &Arc<Chunk>, cached: Cached) {
        self.learn(chunk, &cached.image);
        self.insert(chunk, Resident::Full(cached));
    }

    /// Scrubbing evicts even a valid cached copy before reading disk.
    pub(crate) fn verify(&self, chunk: &Arc<Chunk>) -> Result<Image> {
        let id = &chunk.meta().id;
        self.shard(id).lock().unwrap().remove(id);
        load(chunk)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::os::unix::fs::FileExt;
    use threefs_chunk::ChunkEngine;
    use threefs_core::ChunkVer;

    struct Scratch(std::path::PathBuf);

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn scratch(name: &str) -> Scratch {
        let path = std::env::temp_dir().join(format!("cache-{name}-{}", std::process::id()));
        fs::create_dir(&path).unwrap();
        Scratch(path)
    }

    /// A valid image without receipts that takes `len` bytes in all.
    fn image(version: u32, len: usize) -> Image {
        let mut bytes = b"3FV\x01\x01\0\0\0".to_vec();
        bytes.extend_from_slice(&(len as u32 - 12).to_be_bytes());
        bytes.resize(len, version as u8);
        Image {
            version: ChunkVer(version),
            bytes: bytes.into(),
        }
    }

    #[test]
    fn only_a_checksum_mismatch_counts_as_damage() {
        for code in (1..).map_while(|n| StatusCode::try_from(n).ok()) {
            let result = intact::<()>(Err(ThreeFsError::new(code, "read failed")));
            if code == StatusCode::ChecksumMismatch {
                assert_eq!(result, Ok(None));
            } else {
                assert_eq!(result.unwrap_err().code(), code);
            }
        }
        assert_eq!(intact(Ok(1)), Ok(Some(1)));
        let interrupted = std::io::Error::from_raw_os_error(5);
        assert!(intact::<()>(Err(interrupted.into())).is_err());
    }

    #[test]
    fn invalid_images_with_a_good_checksum_are_never_cached() -> Result<()> {
        let dir = scratch("invalid");
        let engine = ChunkEngine::open(&dir.0)?;
        let cache = HotChunkCache::default();
        let chunk = engine.put(ChunkId::new(b"key"), ChunkVer(1), b"no image")?;
        for _ in 0..2 {
            for result in [
                cache.read(&chunk).map(drop),
                cache.reply(&chunk, cache.hit(&chunk)).map(drop),
                cache.verify(&chunk).map(drop),
            ] {
                assert_eq!(result.unwrap_err().code(), StatusCode::ChecksumMismatch);
            }
            assert!(cache.hit(&chunk).is_none() && cache.peek(&chunk).is_none());
        }
        Ok(())
    }

    #[test]
    fn written_images_hit_only_for_their_own_handle_and_verify_rereads_disk() -> Result<()> {
        let dir = scratch("handles");
        let engine = ChunkEngine::open_with_config(
            &dir.0,
            threefs_chunk::EngineConfig {
                max_chunk: 1 << 20,
                regions: 17,
            },
        )?;
        let cache = HotChunkCache::default();
        let id = ChunkId::new(b"key");
        for len in [100, INLINE_BYTES] {
            let base = engine.get(&id).map_or(0, |c| c.meta().version.get());
            let old = image(base + 1, len);
            let first = engine.put(id.clone(), old.version, &old.bytes)?;
            cache.written(&first, &old);
            assert_eq!(cache.hit(&first).unwrap().image, old);
            // Staging caches the new image, but the committed handle misses.
            let new = image(base + 2, len);
            let staged = engine.stage(id.clone(), new.version, &new.bytes)?;
            cache.written(&staged, &new);
            assert!(cache.hit(&engine.get(&id)?).is_none());
            engine.commit(&id, new.version)?;
            let current = engine.get(&id)?;
            assert_eq!(cache.hit(&current).unwrap().image, new);
            assert!(cache.hit(&first).is_none());

            // One encoding serves every later read of the same image.
            let a = cache.reply(&current, cache.hit(&current))?;
            let b = cache.reply(&current, cache.hit(&current))?;
            assert_eq!(a.bytes().as_ptr(), b.bytes().as_ptr());
            assert_eq!(a.bytes().slice(10..), new.bytes);
            assert_eq!(a, RawPayload::from(a.bytes().clone()));

            let at = engine.config().offset(current.meta().position);
            fs::OpenOptions::new()
                .write(true)
                .open(dir.0.join("extents.bin"))?
                .write_all_at(b"!", at)?;
            assert_eq!(cache.read(&current)?, new);
            let error = cache.verify(&current).unwrap_err();
            assert_eq!(error.code(), StatusCode::ChecksumMismatch);
            assert!(cache.hit(&current).is_none());
            assert!(cache.read(&current).is_err());
        }
        Ok(())
    }

    #[test]
    fn a_large_write_retains_only_what_the_next_overwrite_needs() -> Result<()> {
        use crate::{Mutation, RequestId};
        use threefs_core::{ChannelId, ChannelSeqNum, ClientId, FeatureFlags};

        let dir = scratch("prefix");
        let engine = ChunkEngine::open_with_config(
            &dir.0,
            threefs_chunk::EngineConfig {
                max_chunk: 1 << 20,
                regions: 17,
            },
        )?;
        let cache = HotChunkCache::default();
        let request = RequestId {
            client: ClientId(1),
            channel: ChannelId(1),
            sequence: ChannelSeqNum(1),
        };
        let len = crate::MAX_VALUE as u32;
        let write = Mutation::Write {
            offset: 0,
            data: vec![7; len as usize].into(),
        };
        let value::Outcome::Update(image) =
            value::apply(None, request, &write, FeatureFlags::DEFAULT)?
        else {
            unreachable!()
        };
        let chunk = engine.put(ChunkId::new(b"key"), image.version, &image.bytes)?;
        cache.written(&chunk, &image);
        assert!(cache.hit(&chunk).is_none());
        assert!(cache.covered(&chunk, len - 1).is_none());
        let expected = value::covered_prefix(&image, len)?;
        assert_eq!(cache.covered(&chunk, len), expected);
        assert!(
            cache
                .images
                .iter()
                .map(|s| s.lock().unwrap().charged)
                .sum::<usize>()
                < 1024
        );
        // A read brings in the whole image, which serves both purposes.
        assert_eq!(cache.read(&chunk)?, image);
        assert_eq!(cache.hit(&chunk).unwrap().image, image);
        assert_eq!(cache.covered(&chunk, len), expected);
        assert!(cache.covered(&chunk, len - 1).is_none());
        Ok(())
    }

    #[test]
    fn a_shard_evicts_the_least_recently_used_within_its_byte_budget() -> Result<()> {
        let dir = scratch("budget");
        let engine = ChunkEngine::open_with_config(
            &dir.0,
            threefs_chunk::EngineConfig {
                max_chunk: 1 << 20,
                regions: 17,
            },
        )?;
        let cache = HotChunkCache::default();
        let ids: Vec<_> = (0_u32..)
            .map(|n| ChunkId::new(n.to_be_bytes()))
            .filter(|id| (crc32c(id.as_bytes()) as usize).is_multiple_of(SHARDS))
            .take(40)
            .collect();
        let size = crate::MAX_VALUE;
        let capacity = SHARD_BYTES / (size + 4 + ENTRY_BYTES);
        let mut chunks = Vec::new();
        for id in &ids {
            let chunk = engine.put(id.clone(), ChunkVer(1), &image(1, size).bytes)?;
            let first = cache.read(&chunk)?;
            let again = cache.read(&chunk)?;
            assert_eq!(first.bytes.as_ptr(), again.bytes.as_ptr());
            chunks.push(chunk);
            // Keep the very first key warm throughout.
            assert!(cache.hit(&chunks[0]).is_some());
        }
        let resident: Vec<_> = chunks.iter().map(|c| cache.hit(c).is_some()).collect();
        assert_eq!(resident.iter().filter(|&&hit| hit).count(), capacity);
        assert!(resident[0] && resident[ids.len() - capacity + 1..].iter().all(|&hit| hit));
        {
            let shard = cache.images[0].lock().unwrap();
            assert_eq!(shard.entries.len(), shard.order.len());
            assert!(shard.charged <= SHARD_BYTES);
            assert_eq!(
                shard.charged,
                shard.entries.values().map(|e| e.charge).sum::<usize>()
            );
        }
        cache.clear();
        assert!(chunks.iter().all(|c| cache.hit(c).is_none()));
        Ok(())
    }
}
