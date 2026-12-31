//! Copies out of the page cache that never start a disk read.
#![allow(unsafe_code)]

use std::fs::File;
use std::io::IoSliceMut;
use std::os::fd::AsRawFd;

use rustix::io::{ReadWriteFlags, preadv2};

use crate::arena::PAGE;

// Not every libc target names it. New system calls share one number across
// architectures, apart from Alpha, which Rust has no Linux target for.
const SYS_CACHESTAT: libc::c_long = 451;

/// Fill `out` from the page cache, or say that it was not possible. Errors
/// count as a miss, since the read that follows will report them.
///
/// `RWF_NOWAIT` alone will not do. On a miss it starts filling the cache before
/// it gives up, so the device reads everything twice.
pub fn copy(file: &File, out: &mut [u8], offset: u64) -> bool {
    let len = out.len();
    let page = PAGE as u64;
    let pages = (offset + len as u64).div_ceil(page) - offset / page;
    resident(file, offset, len) == Some(pages)
        && preadv2(
            file,
            &mut [IoSliceMut::new(out)],
            offset,
            ReadWriteFlags::NOWAIT,
        ) == Ok(len)
}

/// Cached pages in this range. Always `None` before Linux 6.5.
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
    // The first field is `nr_cache`. Machines with larger pages report fewer
    // of them, which reads as a miss.
    (result == 0).then_some(stat[0])
}
