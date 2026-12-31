//! The public face: one ring and its buffers per extent file.

use std::any::Any;
use std::fs::File;
use std::io::{self, ErrorKind};
use std::ops::{Deref, Range};
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use std::sync::Arc;

use crate::arena::{Arena, PAGE, Slot};
use crate::cache;
use crate::ring::Driver;

/// Keeps an extent from being reused. The read holds it until the kernel has
/// finished, even if the caller has gone.
pub type Pin = Arc<dyn Any + Send + Sync>;

/// Longest supported read. The extra page is for extents that start inside one.
pub const MAX_READ: usize = 512 << 10;

// Registered buffers stay resident, so give small reads many small ones.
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
        let small = Arena::new(SMALL.0, SMALL.1);
        let large = Arena::new(LARGE.0, LARGE.1);
        let driver = Driver::start(direct, vec![small.clone(), large.clone()])?;
        Ok(Self {
            buffered,
            small,
            large,
            driver,
        })
    }

    /// Read exactly `len` bytes. They must not change while `pin` is held.
    /// Waits for a buffer when too many reads are in progress.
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
            slot = self.driver.read(slot, start, range.end, pin).await?;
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
