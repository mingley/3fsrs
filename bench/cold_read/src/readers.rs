//! The designs under test. Each read returns after its CRC32C is checked.

use std::fs::File;
use std::io::{self, ErrorKind, IoSliceMut};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use rustix::buffer::spare_capacity;
use rustix::io::{Errno, ReadWriteFlags, pread, preadv2};
use threefs_core::crc32c;

use crate::arena::{Arena, PAGE, Slot};
use crate::ring::Driver;

#[derive(Clone, Copy, Debug)]
pub struct Extent {
    pub offset: u64,
    pub len: usize,
    pub crc: u32,
}

impl Extent {
    pub fn verify(&self, data: &[u8]) -> io::Result<()> {
        if crc32c(&data[..self.len]) == self.crc {
            Ok(())
        } else {
            Err(io::Error::new(ErrorKind::InvalidData, "CRC32C mismatch"))
        }
    }
}

pub enum Data {
    Heap(Vec<u8>),
    Slot(Slot, usize),
}

impl std::ops::Deref for Data {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        match self {
            Self::Heap(data) => data,
            Self::Slot(slot, len) => &slot[..*len],
        }
    }
}

pub fn open(path: &Path, direct: bool) -> io::Result<File> {
    let flags = if direct { libc::O_DIRECT } else { 0 };
    File::options().read(true).custom_flags(flags).open(path)
}

pub enum Reader {
    /// What the storage service does today: a blocking task reads through the
    /// page cache into fresh memory.
    Buffered(Files),
    /// The same task with direct I/O and a reused buffer. It separates the
    /// effect of direct I/O from that of io_uring.
    Direct(Files, Arc<Arena>),
    Uring(Driver),
    /// Copy from the page cache on the calling task if every byte is there.
    /// Otherwise read as `Uring` does.
    Hybrid(Files, Driver),
}

/// Threads sharing one open file contend for its reference count.
#[derive(Clone)]
pub struct Files(Arc<[File]>);

impl Files {
    fn open(path: &Path, direct: bool) -> io::Result<Self> {
        (0..8)
            .map(|_| open(path, direct))
            .collect::<io::Result<_>>()
            .map(Self)
    }

    fn mine(&self) -> &File {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        thread_local!(static THREAD: usize = NEXT.fetch_add(1, Ordering::Relaxed));
        &self.0[THREAD.with(|n| *n) % self.0.len()]
    }
}

impl Reader {
    pub fn buffered(path: &Path) -> io::Result<Self> {
        Ok(Self::Buffered(Files::open(path, false)?))
    }

    pub fn direct(path: &Path, arena: Arc<Arena>) -> io::Result<Self> {
        Ok(Self::Direct(Files::open(path, true)?, arena))
    }

    pub fn uring(path: &Path, arena: Arc<Arena>) -> io::Result<Self> {
        Ok(Self::Uring(Driver::start(open(path, true)?, arena)?))
    }

    pub fn hybrid(path: &Path, arena: Arc<Arena>) -> io::Result<Self> {
        let driver = Driver::start(open(path, true)?, arena)?;
        Ok(Self::Hybrid(Files::open(path, false)?, driver))
    }

    pub async fn read(&self, extent: Extent) -> io::Result<Data> {
        match self {
            Self::Buffered(files) => {
                let files = files.clone();
                blocking(move || {
                    let mut data = Vec::with_capacity(extent.len);
                    while data.len() < extent.len {
                        let at = extent.offset + data.len() as u64;
                        match pread(files.mine(), spare_capacity(&mut data), at) {
                            Ok(0) => return Err(ErrorKind::UnexpectedEof.into()),
                            Ok(_) | Err(Errno::INTR) => {}
                            Err(e) => return Err(e.into()),
                        }
                    }
                    data.truncate(extent.len);
                    extent.verify(&data)?;
                    Ok(Data::Heap(data))
                })
                .await
            }
            Self::Direct(files, arena) => {
                let files = files.clone();
                let mut slot = arena.acquire().await;
                blocking(move || {
                    read_direct(files.mine(), &mut slot, extent)?;
                    extent.verify(&slot)?;
                    Ok(Data::Slot(slot, extent.len))
                })
                .await
            }
            Self::Uring(driver) => {
                let slot = driver.buffer().await;
                let slot = driver.read(slot, extent.offset, extent.len).await?;
                extent.verify(&slot)?;
                Ok(Data::Slot(slot, extent.len))
            }
            Self::Hybrid(files, driver) => {
                let mut slot = driver.buffer().await;
                if !cached(files.mine(), &mut slot[..extent.len], extent.offset) {
                    slot = driver.read(slot, extent.offset, extent.len).await?;
                }
                extent.verify(&slot)?;
                Ok(Data::Slot(slot, extent.len))
            }
        }
    }
}

/// Fill `out` from the page cache, or say that it was not possible. Errors
/// count as a miss, since the direct read will report them.
///
/// `RWF_NOWAIT` alone will not do. On a miss it starts filling the cache before
/// it gives up, so the device reads everything twice.
fn cached(file: &File, out: &mut [u8], offset: u64) -> bool {
    let len = out.len();
    let pages = (len as u64).div_ceil(PAGE as u64);
    resident(file, offset, len) == Some(pages)
        && preadv2(
            file,
            &mut [IoSliceMut::new(out)],
            offset,
            ReadWriteFlags::NOWAIT,
        ) == Ok(len)
}

// The number is the same on x86-64 and AArch64. Not every libc target names it.
const SYS_CACHESTAT: libc::c_long = 451;

/// Pages of this range in the page cache. Needs Linux 6.5.
fn resident(file: &File, offset: u64, len: usize) -> Option<u64> {
    let range = [offset, len as u64];
    let mut stat = [0u64; 5];
    // SAFETY: the kernel reads `struct cachestat_range`, two u64, and writes
    // `struct cachestat`, five u64. Both arrays are live for the call.
    let result = unsafe {
        libc::syscall(
            SYS_CACHESTAT,
            file.as_raw_fd(),
            range.as_ptr(),
            stat.as_mut_ptr(),
            0,
        )
    };
    // The first field is `nr_cache`.
    (result == 0).then_some(stat[0])
}

async fn blocking(read: impl FnOnce() -> io::Result<Data> + Send + 'static) -> io::Result<Data> {
    tokio::task::spawn_blocking(read)
        .await
        .map_err(io::Error::other)?
}

fn read_direct(file: &File, slot: &mut Slot, extent: Extent) -> io::Result<()> {
    let end = extent.len.next_multiple_of(PAGE);
    let mut done = 0;
    while done < extent.len {
        match file.read_at(&mut slot[done..end], extent.offset + done as u64) {
            Ok(n) => {
                done += n;
                if done < extent.len && (n == 0 || !done.is_multiple_of(PAGE)) {
                    return Err(ErrorKind::UnexpectedEof.into());
                }
            }
            Err(e) if e.kind() == ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}
