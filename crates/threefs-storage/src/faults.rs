//! Disk faults on request, for tests of this workspace. Without the feature
//! `fault-injection` nothing here does anything, and the server has no method
//! to ask for them.

use std::path::Path;

use threefs_chunk::{Chunk, ChunkEngine};
use threefs_core::Result;

/// Where a disk can stop answering while it is opened.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Opening {
    /// Before anything is read.
    Identity,
    /// Before the engine opens its files.
    Engine,
    /// After all work, and with the engine locked.
    End,
}

#[cfg(not(feature = "fault-injection"))]
mod plan {
    use super::*;

    pub(super) fn check(_: *const ChunkEngine, _: bool) -> Result<()> {
        Ok(())
    }

    pub(super) fn check_read(_: *const Chunk) -> Result<()> {
        Ok(())
    }

    pub(super) fn check_log(_: *const ChunkEngine) {}

    pub(super) fn opening(_: &Path, _: Opening) {}
}

#[cfg(feature = "fault-injection")]
pub(crate) mod plan {
    use std::io;
    use std::path::PathBuf;
    use std::sync::mpsc::{Receiver, Sender, channel};
    use std::sync::{Arc, Mutex, Weak};
    use std::thread;
    use std::time::Duration;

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
        /// Does not return until the fault is gone.
        Hangs,
        /// Writes data, but then the log hangs, if several share it.
        LogHangs,
        /// Panics once, as a bug would.
        Panics,
    }

    static WRITES: Mutex<Vec<(Weak<ChunkEngine>, WriteFault)>> = Mutex::new(Vec::new());
    /// Extents that cannot be read. New versions go to other ones.
    static READS: Mutex<Vec<Weak<Chunk>>> = Mutex::new(Vec::new());

    static OPENINGS: Mutex<Vec<(PathBuf, Opening, Receiver<()>)>> = Mutex::new(Vec::new());

    /// The next attempt to open the target in this directory stops there until
    /// the returned sender is used or dropped.
    pub fn hang_opening(dir: &Path, at: Opening) -> Sender<()> {
        let (release, held) = channel();
        let mut openings = OPENINGS.lock().unwrap();
        openings.push((dir.to_owned(), at, held));
        release
    }

    /// Whether an attempt has yet to get there.
    #[cfg(test)]
    pub(crate) fn is_expected(dir: &Path) -> bool {
        OPENINGS.lock().unwrap().iter().any(|o| o.0 == dir)
    }

    pub(super) fn opening(dir: &Path, at: Opening) {
        let held = {
            let mut openings = OPENINGS.lock().unwrap();
            let found = openings.iter().position(|o| o.0 == dir && o.1 == at);
            found.map(|index| openings.remove(index).2)
        };
        let _ = held.map(|held| held.recv());
    }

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

    fn fault(engine: *const ChunkEngine) -> Option<WriteFault> {
        let writes = WRITES.lock().unwrap();
        let found = writes.iter().find(|(other, _)| other.as_ptr() == engine);
        found.map(|(_, fault)| *fault)
    }

    fn wait_out(engine: *const ChunkEngine, hang: WriteFault) {
        while fault(engine) == Some(hang) {
            thread::sleep(Duration::from_millis(1));
        }
    }

    pub(super) fn check_log(engine: *const ChunkEngine) {
        wait_out(engine, WriteFault::LogHangs);
    }

    pub(super) fn check(engine: *const ChunkEngine, reserve: bool) -> Result<()> {
        wait_out(engine, WriteFault::Hangs);
        let error = match fault(engine) {
            None | Some(WriteFault::Hangs | WriteFault::LogHangs) => return Ok(()),
            Some(WriteFault::Panics) => {
                let mut writes = WRITES.lock().unwrap();
                writes.retain(|(other, _)| other.as_ptr() != engine);
                drop(writes);
                panic!("injected");
            }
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

/// Call between the data and the log records of several writes.
pub(crate) fn log(engine: &ChunkEngine) {
    plan::check_log(engine);
}

/// Call at each step of opening the target in this directory.
pub(crate) fn opening(dir: &Path, at: Opening) {
    plan::opening(dir, at);
}
