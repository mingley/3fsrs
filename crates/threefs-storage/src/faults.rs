//! Disk faults on request, for tests of this workspace. Without the feature
//! `fault-injection` nothing here does anything, and the server has no method
//! to ask for them.

use threefs_chunk::{Chunk, ChunkEngine};
use threefs_core::Result;

#[cfg(not(feature = "fault-injection"))]
mod plan {
    use super::*;

    pub(super) fn check(_: *const ChunkEngine, _: bool) -> Result<()> {
        Ok(())
    }

    pub(super) fn check_read(_: *const Chunk) -> Result<()> {
        Ok(())
    }
}

#[cfg(feature = "fault-injection")]
pub(crate) mod plan {
    use std::io;
    use std::sync::{Arc, Mutex, Weak};

    use super::*;

    /// What every write of new data reports.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum WriteFault {
        /// `ENOSPC`, except for removals that may use the engine's reserve.
        Full,
        /// `EROFS`
        ReadOnly,
        /// `EIO`
        Broken,
    }

    static WRITES: Mutex<Vec<(Weak<ChunkEngine>, WriteFault)>> = Mutex::new(Vec::new());
    /// Extents that cannot be read. New versions go to other ones.
    static READS: Mutex<Vec<Weak<Chunk>>> = Mutex::new(Vec::new());

    pub(crate) fn fail_writes(engine: &Arc<ChunkEngine>, fault: Option<WriteFault>) {
        let mut writes = WRITES.lock().unwrap();
        writes
            .retain(|(other, _)| other.strong_count() > 0 && other.as_ptr() != Arc::as_ptr(engine));
        writes.extend(fault.map(|fault| (Arc::downgrade(engine), fault)));
    }

    pub(crate) fn fail_reads(chunk: &Arc<Chunk>) {
        let mut reads = READS.lock().unwrap();
        reads.retain(|other| other.strong_count() > 0);
        reads.push(Arc::downgrade(chunk));
    }

    pub(super) fn check(engine: *const ChunkEngine, reserve: bool) -> Result<()> {
        let writes = WRITES.lock().unwrap();
        let found = writes.iter().find(|(other, _)| other.as_ptr() == engine);
        let error = match found.map(|(_, fault)| fault) {
            None => return Ok(()),
            Some(WriteFault::Full) if reserve => return Ok(()),
            Some(WriteFault::Full) => io::ErrorKind::StorageFull,
            Some(WriteFault::ReadOnly) => io::ErrorKind::ReadOnlyFilesystem,
            Some(WriteFault::Broken) => io::ErrorKind::Other,
        };
        Err(io::Error::from(error).into())
    }

    pub(super) fn check_read(chunk: *const Chunk) -> Result<()> {
        let reads = READS.lock().unwrap();
        if reads.iter().any(|other| other.as_ptr() == chunk) {
            return Err(io::Error::other("injected read error").into());
        }
        Ok(())
    }
}

/// Call before the engine writes data. `reserve` is for data that may use its
/// reserve.
pub(crate) fn write(engine: &ChunkEngine, reserve: bool) -> Result<()> {
    plan::check(engine, reserve)
}

/// Call before reading the extent of this very handle.
pub(crate) fn read(chunk: &Chunk) -> Result<()> {
    plan::check_read(chunk)
}
