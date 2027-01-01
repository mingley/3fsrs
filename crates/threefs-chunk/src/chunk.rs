//! Pinned, immutable extents and verified reads.

use std::fs::File;
use std::io::{self, ErrorKind};
use std::ops::Range;
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::Path;
use std::sync::Arc;
#[cfg(all(target_os = "linux", feature = "io-uring"))]
use std::sync::OnceLock;
use std::sync::atomic::{AtomicUsize, Ordering};
#[cfg(all(target_os = "linux", feature = "io-uring"))]
use std::task::Poll;
use std::thread;

use rustix::buffer::spare_capacity;
use rustix::io::Errno;
use threefs_core::{Result, ThreeFsError, crc32c, crc32c_combine};
#[cfg(all(target_os = "linux", feature = "io-uring"))]
use threefs_io::{ExtentReader, open_direct};

use crate::patch::Slot;
use crate::{ChunkMeta, corrupt, invalid};

// Every positioned read pins its open file description by updating a shared
// reference count in the kernel. Threads reading through one descriptor
// contend for that cache line, so spread them over independent descriptions.
#[derive(Debug)]
pub(crate) struct ExtentFile {
    // Holds the advisory lock and performs all writes.
    writer: File,
    readers: Box<[File]>,
    // Opened by the first direct read. `None` inside if this system refused.
    #[cfg(all(target_os = "linux", feature = "io-uring"))]
    direct: OnceLock<Option<ExtentReader>>,
    #[cfg(all(target_os = "linux", feature = "io-uring"))]
    path: Box<Path>,
    #[cfg(test)]
    pub(crate) disk: crate::power_tests::Disk,
}

impl ExtentFile {
    /// Take ownership of the locked `writer`, opened from `path`.
    pub(crate) fn new(writer: File, path: &Path) -> io::Result<Self> {
        let count = thread::available_parallelism().map_or(1, usize::from) * 2;
        let readers = (0..count.clamp(2, 64))
            .map(|_| same_file(&writer, File::open(path)?))
            .collect::<io::Result<_>>()?;
        Ok(Self {
            writer,
            readers,
            #[cfg(all(target_os = "linux", feature = "io-uring"))]
            direct: OnceLock::new(),
            #[cfg(all(target_os = "linux", feature = "io-uring"))]
            path: path.into(),
            #[cfg(test)]
            disk: Default::default(),
        })
    }

    #[cfg(all(target_os = "linux", feature = "io-uring"))]
    fn direct(&self) -> Option<&ExtentReader> {
        let open = || {
            let direct = same_file(&self.writer, open_direct(&self.path)?)?;
            ExtentReader::new(self.readers[0].try_clone()?, direct)
        };
        self.direct.get_or_init(|| open().ok()).as_ref()
    }

    /// Give the blocks of a range back to the file system, where it can do so.
    /// They read as zeros then. Elsewhere this leaves them alone.
    pub(crate) fn punch_hole(&self, offset: u64, len: u64) -> io::Result<()> {
        #[cfg(target_os = "linux")]
        {
            use rustix::fs::{FallocateFlags, fallocate};
            let flags = FallocateFlags::PUNCH_HOLE | FallocateFlags::KEEP_SIZE;
            match fallocate(&self.writer, flags, offset, len) {
                // The space is still good for new chunks.
                Err(Errno::OPNOTSUPP | Errno::NOSYS) => {}
                result => result?,
            }
        }
        #[cfg(not(target_os = "linux"))]
        let _ = (offset, len);
        Ok(())
    }

    #[cfg(not(test))]
    pub(crate) fn punch(&self, offset: u64, len: u64) -> io::Result<()> {
        self.punch_hole(offset, len)
    }

    fn reader(&self) -> &File {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        thread_local!(static THREAD: usize = NEXT.fetch_add(1, Ordering::Relaxed));
        // Destructors of other thread-locals may still read during exit.
        let thread = THREAD.try_with(|&n| n).unwrap_or(0);
        &self.readers[thread % self.readers.len()]
    }
}

fn same_file(expected: &File, file: File) -> io::Result<File> {
    let (expected, actual) = (expected.metadata()?, file.metadata()?);
    if (actual.dev(), actual.ino()) != (expected.dev(), expected.ino()) {
        return Err(io::Error::other("extent file replaced while opening"));
    }
    Ok(file)
}

impl std::ops::Deref for ExtentFile {
    type Target = File;
    fn deref(&self) -> &File {
        &self.writer
    }
}

impl Drop for ExtentFile {
    fn drop(&mut self) {
        // An overlapping fork/exec may temporarily inherit a duplicate
        // descriptor. Release the advisory lock at the last local pin instead
        // of waiting for another process to close it at exec.
        let _ = self.writer.unlock();
    }
}

/// Bytes that one entry of [`BlockSums`] covers.
pub const BLOCK: usize = 8 << 10;

/// Bytes from disk that were not compared with any checksum. A caller needs its
/// own reason to believe them.
#[derive(Debug, PartialEq, Eq)]
pub struct Unverified(pub Vec<u8>);

/// A CRC32C for each block of one chunk. It is proven to agree with the
/// checksum of the whole chunk, so a part that matches it is as good as one
/// that was cut from a verified whole.
#[derive(Debug, PartialEq, Eq)]
pub struct BlockSums {
    pub(crate) sums: Box<[u32]>,
    pub(crate) len: u32,
    pub(crate) checksum: u32,
}

impl BlockSums {
    /// Memory that it takes.
    pub fn size(&self) -> usize {
        size_of::<Self>() + size_of_val(&*self.sums)
    }

    /// The smallest run of blocks that contains `range`, as byte positions.
    pub(crate) fn blocks(&self, range: &Range<usize>) -> Range<usize> {
        let len = self.len as usize;
        let start = range.start.min(len) / BLOCK * BLOCK;
        start..range.end.next_multiple_of(BLOCK).clamp(start, len)
    }

    fn check(&self, start: usize, data: &[u8]) -> bool {
        let sums = self.sums.iter().skip(start / BLOCK);
        data.chunks(BLOCK)
            .zip(sums)
            .all(|(block, &sum)| crc32c(block) == sum)
    }
}

/// Immutable handle. The allocation and process lock outlive the index entry
/// if a reader keeps this handle after the chunk is replaced.
#[derive(Debug)]
pub struct Chunk {
    /// Written by this engine rather than recovered from the log.
    pub(crate) written: bool,
    pub(crate) meta: ChunkMeta,
    pub(crate) base: Arc<Slot>,
    /// One for each of `meta.layers`.
    pub(crate) upper: Vec<Arc<Slot>>,
    pub(crate) file: Arc<ExtentFile>,
}

fn read_error(error: io::Error) -> ThreeFsError {
    if error.kind() == ErrorKind::UnexpectedEof {
        corrupt("truncated chunk extent")
    } else {
        error.into()
    }
}

impl Chunk {
    pub fn meta(&self) -> &ChunkMeta {
        &self.meta
    }

    /// Fill `out`, whose length must equal `meta().len`, with verified bytes.
    /// Reusing one buffer avoids the cost of allocating, faulting in and
    /// freeing memory for each value. On error `out` is zeroed, so unverified
    /// bytes never reach the caller.
    pub fn read_into(&self, out: &mut [u8]) -> Result<()> {
        if out.len() != self.meta.len as usize {
            return Err(invalid("buffer length differs from chunk length"));
        }
        let result = self.fill(0, out).and_then(|()| self.verify(out));
        if result.is_err() {
            out.fill(0);
        }
        result
    }

    /// Verify before returning any bytes to the caller.
    pub fn read(&self) -> Result<Vec<u8>> {
        #[cfg(test)]
        for slot in [&self.base].into_iter().chain(&self.upper) {
            if (self.file.disk.unreadable.lock().unwrap()).contains(&slot.offset) {
                return Err(read_error(Errno::IO.into()));
            }
        }
        let len = self.meta.base_len as usize;
        let mut data = Vec::with_capacity(self.meta.len as usize);
        // The kernel overwrites every byte. Appending its output to the spare
        // capacity avoids writing zeros over the same memory first.
        while data.len() < len {
            let offset = self.base.offset + data.len() as u64;
            match rustix::io::pread(self.file.reader(), spare_capacity(&mut data), offset) {
                Ok(0) => return Err(read_error(ErrorKind::UnexpectedEof.into())),
                Ok(_) | Err(Errno::INTR) => {}
                Err(error) => return Err(read_error(error.into())),
            }
        }
        // A Vec may reserve more than requested, and so read past the extent.
        data.truncate(len);
        data.resize(self.meta.len as usize, 0);
        // All of the base and then the changes takes fewer reads than its
        // pieces in between.
        for (at, part) in self.changes() {
            let read = self.file.reader().read_exact_at(&mut data[part], at);
            read.map_err(read_error)?;
        }
        self.verify(&data)?;
        Ok(data)
    }

    /// Read the bytes from `start` on without checking them.
    fn fill(&self, start: usize, out: &mut [u8]) -> Result<()> {
        let range = start..start + out.len();
        let read = |out: &mut [u8], at| {
            let result = self.file.reader().read_exact_at(out, at);
            result.map_err(read_error)
        };
        if let Some(at) = self.contiguous(&range) {
            return read(out, at);
        }
        for (at, part) in self.pieces(range) {
            read(&mut out[part.start - start..part.end - start], at)?;
        }
        Ok(())
    }

    /// Checksums for [`Self::read_blocks`], from the bytes of the whole chunk.
    /// `None` if these are not its bytes.
    pub fn block_sums(&self, data: &[u8]) -> Option<BlockSums> {
        let mut whole = 0;
        let sums = data.chunks(BLOCK).map(|block| {
            let sum = crc32c(block);
            whole = crc32c_combine(whole, sum, block.len() as u64);
            sum
        });
        let sums = sums.collect();
        let proven = data.len() == self.meta.len as usize && whole == self.meta.checksum;
        proven.then_some(BlockSums {
            sums,
            len: self.meta.len,
            checksum: self.meta.checksum,
        })
    }

    fn check_sums(&self, sums: &BlockSums) -> Result<()> {
        if (sums.len, sums.checksum) == (self.meta.len, self.meta.checksum) {
            Ok(())
        } else {
            Err(invalid("block checksums of another chunk"))
        }
    }

    /// Verified bytes that include `range`, as far as the chunk goes, and the
    /// position in the chunk where they start. Nothing else is read or checked.
    pub fn read_blocks(&self, sums: &BlockSums, range: Range<usize>) -> Result<(usize, Vec<u8>)> {
        self.check_sums(sums)?;
        let blocks = sums.blocks(&range);
        let mut data = vec![0; blocks.len()];
        self.fill(blocks.start, &mut data)?;
        if !sums.check(blocks.start, &data) {
            return Err(corrupt("chunk block CRC32C mismatch"));
        }
        Ok((blocks.start, data))
    }

    /// The first `len` bytes, or all if there are fewer, without reading or
    /// checking the rest. For surveys of many chunks, never for user data.
    pub fn read_start(&self, len: usize) -> Result<Unverified> {
        let mut data = vec![0; len.min(self.meta.len as usize)];
        self.fill(0, &mut data)?;
        Ok(Unverified(data))
    }

    /// [`Self::read_blocks`] in the way of [`Self::read_direct`], with the same
    /// meaning of `None`.
    pub async fn read_blocks_direct(
        self: &Arc<Self>,
        sums: &BlockSums,
        range: Range<usize>,
    ) -> Option<(usize, Vec<u8>)> {
        #[cfg(all(target_os = "linux", feature = "io-uring"))]
        {
            self.check_sums(sums).ok()?;
            let blocks = sums.blocks(&range);
            let data = if let Some(offset) = self.contiguous(&blocks) {
                let reader = self.file.direct()?;
                let data = reader.read(offset, blocks.len(), self.clone()).await.ok()?;
                sums.check(blocks.start, &data).then(|| data.to_vec())?
            } else {
                let pieces = self.pieces(blocks.clone());
                let data = self.gather(blocks.clone(), pieces).await?;
                sums.check(blocks.start, &data).then_some(data)?
            };
            Some((blocks.start, data))
        }
        #[cfg(not(all(target_os = "linux", feature = "io-uring")))]
        {
            let _ = (sums, range);
            None
        }
    }

    /// Whether `read_direct` can work at all for this engine. The first call sets
    /// up the ring.
    pub fn has_direct_reads(&self) -> bool {
        #[cfg(all(target_os = "linux", feature = "io-uring"))]
        return self.file.direct().is_some();
        #[cfg(not(all(target_os = "linux", feature = "io-uring")))]
        false
    }

    /// Read without blocking the calling task: from the page cache, or else
    /// through io_uring. Only a repeated read fills the page cache. The bytes are
    /// verified.
    ///
    /// `None` means that the caller must use `read`, on a thread that may block.
    /// That covers systems without io_uring, large values and every failure, so
    /// `read` stays the one place that decides what an error means.
    pub async fn read_direct(self: &Arc<Self>) -> Option<Vec<u8>> {
        #[cfg(all(target_os = "linux", feature = "io-uring"))]
        {
            let len = self.meta.len as usize;
            if let Some(offset) = self.contiguous(&(0..len)) {
                let reader = self.file.direct()?;
                let data = reader.read(offset, len, self.clone()).await.ok()?;
                self.verify(&data).ok()?;
                return Some(data.to_vec());
            }
            let base = (self.base.offset, 0..self.meta.base_len as usize);
            let parts = [base].into_iter().chain(self.changes()).collect();
            let data = self.gather(0..len, parts).await?;
            self.verify(&data).ok()?;
            Some(data)
        }
        #[cfg(not(all(target_os = "linux", feature = "io-uring")))]
        None
    }

    /// Read parts of the chunk at the same time, without checking them. Later
    /// parts win where they overlap.
    #[cfg(all(target_os = "linux", feature = "io-uring"))]
    async fn gather(
        self: &Arc<Self>,
        range: Range<usize>,
        parts: Vec<(u64, Range<usize>)>,
    ) -> Option<Vec<u8>> {
        let reader = self.file.direct()?;
        // Each copies its bytes out at once and gives the buffer back. Keeping
        // one while waiting for the next could block all readers for good.
        let reads = parts.iter().map(|(at, part)| async move {
            let data = reader.read(*at, part.len(), self.clone()).await.ok()?;
            Some(data.to_vec())
        });
        let mut out = vec![0; range.len()];
        for ((_, part), data) in parts.iter().zip(join(reads).await) {
            out[part.start - range.start..part.end - range.start].copy_from_slice(&data?);
        }
        Some(out)
    }

    fn verify(&self, data: &[u8]) -> Result<()> {
        if crc32c(data) == self.meta.checksum {
            Ok(())
        } else {
            Err(corrupt("chunk CRC32C mismatch"))
        }
    }
}

/// Drive all futures together until each has its result.
#[cfg(all(target_os = "linux", feature = "io-uring"))]
async fn join<F: Future>(futures: impl Iterator<Item = F>) -> Vec<F::Output> {
    let mut futures: Vec<_> = futures.map(|f| (Box::pin(f), None)).collect();
    std::future::poll_fn(|cx| {
        let mut ready = true;
        for (future, output) in futures.iter_mut().filter(|f| f.1.is_none()) {
            match future.as_mut().poll(cx) {
                Poll::Ready(result) => *output = Some(result),
                Poll::Pending => ready = false,
            }
        }
        if ready {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
    futures.into_iter().filter_map(|f| f.1).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ChunkEngine, EngineConfig};
    use threefs_core::{ChunkId, ChunkVer, StatusCode};

    // Run `check` on chunks covering empty, partial, page-sized and full
    // slots, with write access to the extent file beneath them.
    fn with_chunks(name: &str, check: impl Fn(&Arc<Chunk>, &[u8], &File)) {
        let root = std::env::temp_dir().join(format!("3fsrs-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let config = EngineConfig {
            max_chunk: 128 << 10,
            regions: 4,
        };
        let engine = ChunkEngine::open_with_config(&root, config).unwrap();
        let extents = File::options()
            .write(true)
            .open(root.join("extents.bin"))
            .unwrap();
        // The truncation check cuts the file, so visit later slots first.
        let chunks: Vec<_> = [0, 1, 4095, 4096, 65537, 128 << 10]
            .into_iter()
            .map(|len: usize| {
                let data: Vec<_> = (0..len).map(|i| (i % 251) as u8 + 1).collect();
                let id = ChunkId::new((len as u32).to_be_bytes());
                (engine.put(id, ChunkVer(1), &data).unwrap(), data)
            })
            .collect();
        for (chunk, data) in chunks.iter().rev() {
            check(chunk, data, &extents);
        }
        std::fs::remove_dir_all(&root).unwrap();
    }

    #[test]
    fn a_start_is_read_alone_and_unverified() {
        with_chunks("start", |chunk, data, extents| {
            for len in [0, 1, 4096, 5000, 1 << 20] {
                let start = &data[..len.min(data.len())];
                assert_eq!(chunk.read_start(len).unwrap().0, start);
            }
            if data.len() > 4096 {
                extents
                    .write_all_at(&[0], chunk.base.offset + 4096)
                    .unwrap();
                assert!(chunk.read().is_err());
                assert_eq!(chunk.read_start(4096).unwrap().0, data[..4096]);
                assert_ne!(chunk.read_start(4097).unwrap().0, data[..4097]);
            }
        });
    }

    #[test]
    fn blocks_are_checked_alone_and_only_against_their_own_chunk() {
        let last = std::cell::RefCell::new(None);
        with_chunks("blocks", |chunk, data, extents| {
            let sums = chunk.block_sums(data).unwrap();
            assert!(chunk.block_sums(&[data, b"x"].concat()).is_none());
            if !data.is_empty() {
                let mut other = data.to_vec();
                other[data.len() / 2] ^= 1;
                assert!(chunk.block_sums(&other).is_none());
                assert!(chunk.block_sums(&data[1..]).is_none());
            }
            if let Some(wrong) = last.replace(chunk.block_sums(data)) {
                let refused = chunk.read_blocks(&wrong, 0..1).unwrap_err();
                assert_eq!(refused.code(), StatusCode::InvalidArgument);
            }
            let edges = [0, 1, BLOCK - 1, BLOCK, BLOCK + 1, 65536, 65537, 200_000];
            for start in edges {
                for end in edges.into_iter().filter(|&end| end >= start) {
                    let (at, found) = chunk.read_blocks(&sums, start..end).unwrap();
                    assert_eq!(found, data[at..at + found.len()]);
                    let (from, to) = (start.min(data.len()), end.min(data.len()));
                    assert!(at <= from && at + found.len() >= to, "{start}..{end}");
                    assert!(found.len() < to - from + 2 * BLOCK);
                }
            }
            if data.len() > 3 * BLOCK {
                // Damage in the second block.
                let at = chunk.base.offset + BLOCK as u64 + 5;
                extents.write_all_at(&[0], at).unwrap();
                for (range, intact) in [
                    (0..BLOCK, true),
                    (BLOCK - 1..BLOCK + 1, false),
                    (BLOCK..BLOCK + 1, false),
                    (2 * BLOCK..data.len(), true),
                ] {
                    let read = chunk.read_blocks(&sums, range);
                    match read {
                        Ok(_) => assert!(intact),
                        Err(error) => {
                            assert!(!intact && error.code() == StatusCode::ChecksumMismatch);
                        }
                    }
                }
            }
        });
    }

    fn direct(chunk: &Arc<Chunk>) -> Option<Vec<u8>> {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(chunk.read_direct())
    }

    fn assert_both_fail(chunk: &Arc<Chunk>, message: &str) {
        let mut out = vec![0xaa; chunk.meta.len as usize];
        for error in [
            chunk.read().unwrap_err(),
            chunk.read_into(&mut out).unwrap_err(),
        ] {
            assert_eq!(error.code(), StatusCode::ChecksumMismatch);
            assert!(error.to_string().contains(message), "{error}");
        }
        assert!(out.iter().all(|&b| b == 0), "unverified bytes were exposed");
        assert!(direct(chunk).is_none(), "a bad extent must decline");
    }

    #[test]
    fn reads_match_and_reused_buffers_must_have_the_exact_length() {
        with_chunks("read-into", |chunk, data, _| {
            assert_eq!(chunk.read().unwrap(), data);
            // Compiled out, refused by this system, or equal.
            if let Some(direct) = direct(chunk) {
                assert_eq!(direct, data);
            } else if cfg!(all(target_os = "linux", feature = "io-uring")) {
                eprintln!("direct reads are not available here");
            }
            let mut out = vec![0xaa; data.len() + 1];
            chunk.read_into(&mut out[..data.len()]).unwrap();
            assert_eq!(&out[..data.len()], data);
            assert_eq!(out[data.len()], 0xaa);
            assert_eq!(
                chunk.read_into(&mut out).unwrap_err().code(),
                StatusCode::InvalidArgument
            );
            if let Some(short) = data.len().checked_sub(1) {
                assert_eq!(
                    chunk.read_into(&mut out[..short]).unwrap_err().code(),
                    StatusCode::InvalidArgument
                );
            }
        });
    }

    #[test]
    fn corruption_of_any_sampled_byte_fails_without_exposing_data() {
        with_chunks("read-corrupt", |chunk, data, extents| {
            let len = data.len();
            for at in [0, len / 3, len / 2, len.saturating_sub(1)] {
                let Some(&byte) = data.get(at) else { continue };
                let offset = chunk.base.offset + at as u64;
                extents.write_all_at(&[byte ^ 0x10], offset).unwrap();
                assert_both_fail(chunk, "CRC32C mismatch");
                extents.write_all_at(&[byte], offset).unwrap();
                assert_eq!(chunk.read().unwrap(), data);
            }
        });
    }

    #[test]
    fn truncated_extents_fail_without_exposing_data() {
        with_chunks("read-truncated", |chunk, data, extents| {
            // An empty chunk needs no bytes from the file.
            if !data.is_empty() {
                let end = chunk.base.offset + data.len() as u64;
                for cut in [end - 1, chunk.base.offset] {
                    extents.set_len(cut).unwrap();
                    assert_both_fail(chunk, "truncated chunk extent");
                }
            }
        });
    }

    /// A direct read in flight holds its slot. Replacing the value over and over
    /// must neither reuse that slot nor change the bytes returned.
    #[test]
    fn direct_reads_race_replacement_and_compaction() {
        let root = std::env::temp_dir().join(format!("3fsrs-direct-race-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let config = EngineConfig {
            max_chunk: 8 << 10,
            regions: 5,
        };
        let engine = ChunkEngine::open_with_config(&root, config).unwrap();
        let id = |key: u32| ChunkId::new(key.to_be_bytes());
        let body = |version: u32| vec![version as u8; 5000];
        for key in 0..8 {
            engine.put(id(key), ChunkVer(1), &body(1)).unwrap();
        }
        let done = std::sync::atomic::AtomicBool::new(false);
        let runtime = tokio::runtime::Runtime::new().unwrap();
        std::thread::scope(|scope| {
            let readers: Vec<_> = (0..4)
                .map(|key| {
                    let (engine, done, runtime) = (&engine, &done, &runtime);
                    scope.spawn(move || {
                        while !done.load(Ordering::Relaxed) {
                            let chunk = engine.get(&id(key)).unwrap();
                            // Most reads would otherwise find the page cache full.
                            #[cfg(target_os = "linux")]
                            rustix::fs::fadvise(
                                chunk.file.reader(),
                                0,
                                None,
                                rustix::fs::Advice::DontNeed,
                            )
                            .unwrap();
                            if let Some(data) = runtime.block_on(chunk.read_direct()) {
                                assert_eq!(data, body(chunk.meta.version.0));
                            }
                        }
                    })
                })
                .collect();
            for version in 2..150 {
                for key in 0..8 {
                    engine
                        .put(id(key), ChunkVer(version), &body(version))
                        .unwrap();
                }
                engine.compact_once().unwrap();
            }
            done.store(true, Ordering::Relaxed);
            for reader in readers {
                reader.join().unwrap();
            }
        });
        std::fs::remove_dir_all(&root).unwrap();
    }
}
