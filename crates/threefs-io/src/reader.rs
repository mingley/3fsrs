//! The public face: one ring and its buffers per extent file.

use std::any::Any;
use std::fs::File;
use std::io::{self, ErrorKind};
use std::ops::{Deref, Range};
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use crate::arena::{Arena, PAGE, Slot};
use crate::cache;
use crate::ring::{CACHED, DIRECT, Driver};

/// Keeps an extent from being reused. The read holds it until the kernel has
/// finished, even if the caller has gone.
pub type Pin = Arc<dyn Any + Send + Sync>;

/// Longest supported read: a 512 KiB value and generous room for its metadata.
pub const MAX_READ: usize = 576 << 10;

// Registered buffers stay resident, so give small reads many small ones. The
// extra page is for extents that start inside one.
const SMALL: (u16, usize) = (256, 2 * PAGE);
const LARGE: (u16, usize) = (32, MAX_READ + PAGE);

/// Open `path` for `ExtentReader::new`. The caller must check that it is still
/// the intended file. Some file systems refuse direct I/O.
pub fn open_direct(path: &Path) -> io::Result<File> {
    File::options()
        .read(true)
        .custom_flags(libc::O_DIRECT)
        .open(path)
}

pub struct ExtentReader {
    buffered: File,
    recent: Recent,
    small: Arc<Arena>,
    large: Arc<Arena>,
    driver: Driver,
}

impl std::fmt::Debug for ExtentReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ExtentReader").finish_non_exhaustive()
    }
}

impl ExtentReader {
    /// Both descriptors must refer to one file, and `direct` must come from
    /// `open_direct`. Fails where the kernel lacks or forbids io_uring, or will
    /// not pin the buffers.
    pub fn new(buffered: File, direct: File) -> io::Result<Self> {
        Self::with(buffered, direct, true)
    }

    pub(crate) fn with(buffered: File, direct: File, register: bool) -> io::Result<Self> {
        let small = Arena::new(SMALL.0, SMALL.1);
        let large = Arena::new(LARGE.0, LARGE.1);
        let files = [direct, buffered.try_clone()?];
        let driver = Driver::start(files, vec![small.clone(), large.clone()], register)?;
        Ok(Self {
            buffered,
            recent: Recent::default(),
            small,
            large,
            driver,
        })
    }

    /// Read exactly `len` bytes. They must not change while `pin` is held.
    /// Waits for a buffer when too many reads are in progress.
    ///
    /// Small reads from disk fill the page cache. The first large one of an
    /// extent bypasses it, which is much faster, and a repeated one fills it. So
    /// a working set that fits in memory ends up there.
    pub async fn read(&self, offset: u64, len: usize, pin: Pin) -> io::Result<Buffer> {
        if len > MAX_READ {
            return Err(ErrorKind::Unsupported.into());
        }
        // Direct reads cover whole blocks, and so may include neighbours.
        let lead = (offset % PAGE as u64) as usize;
        let range = lead..lead + len;
        let arena = if range.end <= SMALL.1 {
            &self.small
        } else {
            &self.large
        };
        let mut slot = arena.acquire().await;
        if !cache::copy(&self.buffered, &mut slot[range.clone()], offset) {
            let start = offset - lead as u64;
            let small = range.end <= SMALL.1;
            let source = if small || self.recent.insert(offset) {
                CACHED
            } else {
                DIRECT
            };
            slot = self
                .driver
                .read(source, slot, start, range.end, pin)
                .await?;
        }
        Ok(Buffer { slot, range })
    }

    #[cfg(test)]
    pub(crate) fn available(&self) -> (usize, usize) {
        (self.small.available(), self.large.available())
    }

    #[cfg(test)]
    pub(crate) const BUFFERS: (usize, usize) = (SMALL.0 as usize, LARGE.0 as usize);
}

/// Which extents were read from disk lately. New ones overwrite old ones, so it
/// forgets by itself. A wrong answer costs time, never correctness.
struct Recent(Box<[AtomicU32]>);

impl Default for Recent {
    fn default() -> Self {
        Self((0..1 << 16).map(|_| AtomicU32::new(0)).collect())
    }
}

impl Recent {
    /// Remember this extent. True if it was remembered already.
    fn insert(&self, offset: u64) -> bool {
        let hash = offset.wrapping_add(1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
        let tag = (hash >> 16) as u32 | 1;
        self.0[(hash >> 48) as usize].swap(tag, Ordering::Relaxed) == tag
    }
}

/// The bytes of one read. Copy out anything kept for long: these buffers are
/// few, and later reads wait for them.
pub struct Buffer {
    slot: Slot,
    range: Range<usize>,
}

impl Deref for Buffer {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        &self.slot[self.range.clone()]
    }
}
