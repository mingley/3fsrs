//! Pinned, immutable extents and verified reads.

use std::fs::File;
use std::io::{self, ErrorKind};
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;

use rustix::buffer::spare_capacity;
use rustix::io::Errno;
use threefs_core::{Result, ThreeFsError, crc32c};

use crate::allocator::Lease;
use crate::{ChunkMeta, corrupt, invalid};

// Every positioned read pins its open file description by updating a shared
// reference count in the kernel. Threads reading through one descriptor
// contend for that cache line, so spread them over independent descriptions.
#[derive(Debug)]
pub(crate) struct ExtentFile {
    // Holds the advisory lock and performs all writes.
    writer: File,
    readers: Box<[File]>,
    #[cfg(test)]
    pub(crate) disk: crate::power_tests::Disk,
}

impl ExtentFile {
    /// Take ownership of the locked `writer`, opened from `path`.
    pub(crate) fn new(writer: File, path: &Path) -> io::Result<Self> {
        let count = thread::available_parallelism().map_or(1, usize::from) * 2;
        let expected = writer.metadata()?;
        let readers = (0..count.clamp(2, 64))
            .map(|_| {
                let file = File::open(path)?;
                let actual = file.metadata()?;
                if (actual.dev(), actual.ino()) != (expected.dev(), expected.ino()) {
                    return Err(io::Error::other("extent file replaced while opening"));
                }
                Ok(file)
            })
            .collect::<io::Result<_>>()?;
        Ok(Self {
            writer,
            readers,
            #[cfg(test)]
            disk: Default::default(),
        })
    }

    fn reader(&self) -> &File {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        thread_local!(static THREAD: usize = NEXT.fetch_add(1, Ordering::Relaxed));
        // Destructors of other thread-locals may still read during exit.
        let thread = THREAD.try_with(|&n| n).unwrap_or(0);
        &self.readers[thread % self.readers.len()]
    }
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

/// Immutable handle. The allocation and process lock outlive the index entry
/// if a reader keeps this handle after the chunk is replaced.
#[derive(Debug)]
pub struct Chunk {
    /// Written by this engine rather than recovered from the log.
    pub(crate) written: bool,
    pub(crate) meta: ChunkMeta,
    pub(crate) offset: u64,
    pub(crate) _lease: Lease,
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
        let result = self
            .file
            .reader()
            .read_exact_at(out, self.offset)
            .map_err(read_error)
            .and_then(|()| self.verify(out));
        if result.is_err() {
            out.fill(0);
        }
        result
    }

    /// Verify before returning any bytes to the caller.
    pub fn read(&self) -> Result<Vec<u8>> {
        let len = self.meta.len as usize;
        let mut data = Vec::with_capacity(len);
        // The kernel overwrites every byte. Appending its output to the spare
        // capacity avoids writing zeros over the same memory first.
        while data.len() < len {
            let offset = self.offset + data.len() as u64;
            match rustix::io::pread(self.file.reader(), spare_capacity(&mut data), offset) {
                Ok(0) => return Err(read_error(ErrorKind::UnexpectedEof.into())),
                Ok(_) | Err(Errno::INTR) => {}
                Err(error) => return Err(read_error(error.into())),
            }
        }
        // A Vec may reserve more than requested, and so read past the extent.
        data.truncate(len);
        self.verify(&data)?;
        Ok(data)
    }

    fn verify(&self, data: &[u8]) -> Result<()> {
        if crc32c(data) == self.meta.checksum {
            Ok(())
        } else {
            Err(corrupt("chunk CRC32C mismatch"))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ChunkEngine, EngineConfig};
    use threefs_core::{ChunkId, ChunkVer, StatusCode};

    // Run `check` on chunks covering empty, partial, page-sized and full
    // slots, with write access to the extent file beneath them.
    fn with_chunks(name: &str, check: impl Fn(&Chunk, &[u8], &File)) {
        let root = std::env::temp_dir().join(format!("3fsrs-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let config = EngineConfig {
            slot_size: 128 << 10,
            groups: 1,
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

    fn assert_both_fail(chunk: &Chunk, message: &str) {
        let mut out = vec![0xaa; chunk.meta.len as usize];
        for error in [
            chunk.read().unwrap_err(),
            chunk.read_into(&mut out).unwrap_err(),
        ] {
            assert_eq!(error.code(), StatusCode::ChecksumMismatch);
            assert!(error.to_string().contains(message), "{error}");
        }
        assert!(out.iter().all(|&b| b == 0), "unverified bytes were exposed");
    }

    #[test]
    fn reads_match_and_reused_buffers_must_have_the_exact_length() {
        with_chunks("read-into", |chunk, data, _| {
            assert_eq!(chunk.read().unwrap(), data);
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
                let offset = chunk.offset + at as u64;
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
                let end = chunk.offset + data.len() as u64;
                for cut in [end - 1, chunk.offset] {
                    extents.set_len(cut).unwrap();
                    assert_both_fail(chunk, "truncated chunk extent");
                }
            }
        });
    }
}
