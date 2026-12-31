//! Verified images of extents this replica has read or written, keyed by the
//! exact chunk handle. A staged image can be present before its commit. No
//! reader can name it until the engine publishes that handle.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, Weak};

use bytes::Bytes;
use threefs_chunk::Chunk;
use threefs_core::{ChunkId, Result, StatusCode, crc32c};
use threefs_proto::RawPayload;

use crate::list::EntryState;
use crate::value;
use crate::wire::{self, Image};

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
}

impl Cached {
    pub(crate) fn encoded(image: &Image) -> Result<Self> {
        let (reply, image) = wire::read_reply(image)?;
        Ok(Self {
            image,
            reply: Some(reply),
        })
    }

    pub(crate) fn plain(image: Image) -> Self {
        Self { image, reply: None }
    }

    pub(crate) fn into_reply(self) -> Option<RawPayload> {
        self.reply
    }

    /// Whether answering a read needs neither disk access nor a large copy.
    pub(crate) fn is_cheap(&self) -> bool {
        self.reply.is_some() || self.image.bytes.len() <= INLINE_BYTES
    }
}

enum Resident {
    Full(Cached),
    /// Only the header and receipts of a large written image. Enough to
    /// prepare the next full overwrite.
    Prefix(Image),
}

struct Entry {
    identity: Weak<Chunk>,
    value: Resident,
    charge: usize,
    used: u64,
}

#[derive(Default)]
struct Shard {
    entries: BTreeMap<ChunkId, Entry>,
    /// Least recently used first.
    order: BTreeMap<u64, ChunkId>,
    charged: usize,
    clock: u64,
}

impl Shard {
    fn remove(&mut self, id: &ChunkId) -> Option<Entry> {
        let entry = self.entries.remove(id)?;
        self.order.remove(&entry.used);
        self.charged -= entry.charge;
        Some(entry)
    }
}

/// Read an image from disk. Damage is always a `ChecksumMismatch`, whether the
/// bytes fail their checksum or are no valid image. Nothing else is. Only the
/// result of this function may enter the cache.
pub(crate) fn load(chunk: &Chunk) -> Result<Image> {
    let image = Image {
        version: chunk.meta().version,
        bytes: Bytes::from(chunk.read()?),
    };
    value::check(&image)?;
    Ok(image)
}

/// `None` for a damaged image. A failure to read it says nothing about it and
/// remains an error.
pub(crate) fn intact<T>(loaded: Result<T>) -> Result<Option<T>> {
    match loaded {
        Err(error) if error.code() == StatusCode::ChecksumMismatch => Ok(None),
        other => other.map(Some),
    }
}

#[derive(Default)]
pub(crate) struct HotChunkCache([Mutex<Shard>; SHARDS]);

impl HotChunkCache {
    fn shard(&self, id: &ChunkId) -> &Mutex<Shard> {
        &self.0[crc32c(id.as_bytes()) as usize % SHARDS]
    }

    pub(crate) fn clear(&self) {
        for shard in &self.0 {
            *shard.lock().unwrap() = Shard::default();
        }
    }

    /// Look up this exact handle and mark it as recently used.
    fn touch<T>(&self, chunk: &Arc<Chunk>, op: impl FnOnce(&Resident) -> Option<T>) -> Option<T> {
        let mut shard = self.shard(&chunk.meta().id).lock().unwrap();
        let shard = &mut *shard;
        let entry = shard.entries.get_mut(&chunk.meta().id)?;
        if !std::ptr::eq(entry.identity.as_ptr(), Arc::as_ptr(chunk)) {
            return None;
        }
        shard.clock += 1;
        let id = shard.order.remove(&entry.used)?;
        entry.used = shard.clock;
        shard.order.insert(entry.used, id);
        op(&entry.value)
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
        let shard = self.shard(&chunk.meta().id).lock().unwrap();
        let entry = shard.entries.get(&chunk.meta().id)?;
        std::ptr::eq(entry.identity.as_ptr(), Arc::as_ptr(chunk)).then(|| match &entry.value {
            Resident::Full(cached) => value::describe(&cached.image, true),
            Resident::Prefix(prefix) => value::describe(prefix, false),
        })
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
        // Free large buffers after releasing the shard.
        let mut evicted = Vec::new();
        {
            let mut shard = self.shard(id).lock().unwrap();
            evicted.extend(shard.remove(id));
            while shard.charged + charge > SHARD_BYTES {
                let (_, oldest) = shard.order.pop_first().expect("charged entries");
                evicted.extend(shard.remove(&oldest));
            }
            shard.clock += 1;
            let used = shard.clock;
            shard.charged += charge;
            shard.order.insert(used, id.clone());
            shard.entries.insert(
                id.clone(),
                Entry {
                    identity: Arc::downgrade(chunk),
                    value,
                    charge,
                    used,
                },
            );
        }
    }

    /// Remember the bytes just persisted as `chunk`. The RPC layer checked
    /// them on arrival and the engine derived the extent CRC from them.
    pub(crate) fn written(&self, chunk: &Arc<Chunk>, image: &Image) {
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
        if let Some(value) = value {
            self.insert(chunk, value);
        }
    }

    pub(crate) fn read(&self, chunk: &Arc<Chunk>) -> Result<Image> {
        if let Some(hit) = self.hit(chunk) {
            return Ok(hit.image);
        }
        let image = load(chunk)?;
        let value = Cached {
            image: image.clone(),
            reply: None,
        };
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
            None => load(chunk)?,
        };
        let value = Cached::encoded(&image)?;
        let reply = value.reply.clone().expect("encoded above");
        self.insert(chunk, Resident::Full(value));
        Ok(reply)
    }

    /// Retain an image that was read without the key lock. The caller now holds
    /// it and has checked that `chunk` is still the committed one.
    pub(crate) fn loaded(&self, chunk: &Arc<Chunk>, cached: Cached) {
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
    use threefs_core::{ChunkVer, ThreeFsError};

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
                slot_size: 1 << 20,
                groups: 1,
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

            let at = u64::from(current.meta().position.slot) << 20;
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
                slot_size: 1 << 20,
                groups: 1,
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
                .0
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
                slot_size: 1 << 20,
                groups: 1,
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
            let shard = cache.0[0].lock().unwrap();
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
