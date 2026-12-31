//! Disk faults on request, for tests of this workspace. Without the feature
//! `fault-injection` nothing here does anything, and the server has no method
//! to ask for them.

use threefs_chunk::ChunkEngine;
use threefs_core::Result;

#[cfg(not(feature = "fault-injection"))]
mod plan {
    use super::*;

    pub(super) fn check(_: *const ChunkEngine) -> Result<()> {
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
        /// `ENOSPC`
        Full,
        /// `EROFS`
        ReadOnly,
        /// `EIO`
        Broken,
    }

    static WRITES: Mutex<Vec<(Weak<ChunkEngine>, WriteFault)>> = Mutex::new(Vec::new());

    pub(crate) fn fail_writes(engine: &Arc<ChunkEngine>, fault: Option<WriteFault>) {
        let mut writes = WRITES.lock().unwrap();
        writes
            .retain(|(other, _)| other.strong_count() > 0 && other.as_ptr() != Arc::as_ptr(engine));
        writes.extend(fault.map(|fault| (Arc::downgrade(engine), fault)));
    }

    pub(super) fn check(engine: *const ChunkEngine) -> Result<()> {
        let writes = WRITES.lock().unwrap();
        let found = writes.iter().find(|(other, _)| other.as_ptr() == engine);
        let error = match found.map(|(_, fault)| fault) {
            None => return Ok(()),
            Some(WriteFault::Full) => io::ErrorKind::StorageFull,
            Some(WriteFault::ReadOnly) => io::ErrorKind::ReadOnlyFilesystem,
            Some(WriteFault::Broken) => io::ErrorKind::Other,
        };
        Err(io::Error::from(error).into())
    }
}

/// Call before the engine writes data.
pub(crate) fn write(engine: &ChunkEngine) -> Result<()> {
    plan::check(engine)
}
