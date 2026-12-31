//! Pinned, immutable extents and verified reads.

use std::fs::File;
use std::io::ErrorKind;
use std::os::unix::fs::FileExt;
use std::sync::Arc;

use threefs_core::{Result, crc32c};

use crate::allocator::Lease;
use crate::{ChunkMeta, corrupt};

// An overlapping fork/exec may temporarily inherit a duplicate descriptor.
// Release the advisory lock at the last local pin instead of waiting for
// another process to close its inherited descriptor at exec.
#[derive(Debug)]
pub(crate) struct ExtentFile(pub(crate) File);

impl std::ops::Deref for ExtentFile {
    type Target = File;
    fn deref(&self) -> &File {
        &self.0
    }
}

impl Drop for ExtentFile {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

/// Immutable handle. The allocation and process lock outlive the index entry
/// if a reader keeps this handle after the chunk is replaced.
#[derive(Debug)]
pub struct Chunk {
    pub(crate) meta: ChunkMeta,
    pub(crate) offset: u64,
    pub(crate) _lease: Lease,
    pub(crate) file: Arc<ExtentFile>,
}

impl Chunk {
    pub fn meta(&self) -> &ChunkMeta {
        &self.meta
    }

    /// Verify before returning any bytes to the caller.
    pub fn read(&self) -> Result<Vec<u8>> {
        let mut data = vec![0; self.meta.len as usize];
        if let Err(error) = self.file.read_exact_at(&mut data, self.offset) {
            return Err(if error.kind() == ErrorKind::UnexpectedEof {
                corrupt("truncated chunk extent")
            } else {
                error.into()
            });
        }
        if crc32c(&data) != self.meta.checksum {
            return Err(corrupt("chunk CRC32C mismatch"));
        }
        Ok(data)
    }
}
