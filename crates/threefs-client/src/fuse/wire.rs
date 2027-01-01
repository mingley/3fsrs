//! The FUSE kernel protocol, version 7.31 and later, in native byte order.
//! `linux/fuse.h` defines all layouts and numbers in this file.

use bytes::{BufMut, Bytes, BytesMut};
use rustix::io::Errno;
use threefs_core::{Gid, Uid};
use threefs_proto::services::{EntryKind, Inode, InodeData};

pub const LOOKUP: u32 = 1;
pub const FORGET: u32 = 2;
pub const GETATTR: u32 = 3;
pub const SETATTR: u32 = 4;
pub const READLINK: u32 = 5;
pub const SYMLINK: u32 = 6;
pub const MKNOD: u32 = 8;
pub const MKDIR: u32 = 9;
pub const UNLINK: u32 = 10;
pub const RMDIR: u32 = 11;
pub const RENAME: u32 = 12;
pub const LINK: u32 = 13;
pub const OPEN: u32 = 14;
pub const READ: u32 = 15;
pub const WRITE: u32 = 16;
pub const STATFS: u32 = 17;
pub const RELEASE: u32 = 18;
pub const FSYNC: u32 = 20;
pub const SETXATTR: u32 = 21;
pub const GETXATTR: u32 = 22;
pub const LISTXATTR: u32 = 23;
pub const REMOVEXATTR: u32 = 24;
pub const FLUSH: u32 = 25;
pub const INIT: u32 = 26;
pub const OPENDIR: u32 = 27;
pub const READDIR: u32 = 28;
pub const RELEASEDIR: u32 = 29;
pub const FSYNCDIR: u32 = 30;
pub const CREATE: u32 = 35;
pub const INTERRUPT: u32 = 36;
pub const DESTROY: u32 = 38;
pub const IOCTL: u32 = 39;
pub const BATCH_FORGET: u32 = 42;
pub const FALLOCATE: u32 = 43;
pub const READDIRPLUS: u32 = 44;
pub const RENAME2: u32 = 45;

pub const MAJOR: u32 = 7;
/// The oldest kernel interface with all layouts below. Linux 5.4 has it.
pub const MIN_MINOR: u32 = 31;
pub const MINOR: u32 = 39;

pub const ASYNC_READ: u32 = 1 << 0;
pub const ATOMIC_O_TRUNC: u32 = 1 << 3;
pub const BIG_WRITES: u32 = 1 << 5;
pub const IOCTL_DIR: u32 = 1 << 11;
pub const AUTO_INVAL_DATA: u32 = 1 << 12;
pub const DO_READDIRPLUS: u32 = 1 << 13;
pub const READDIRPLUS_AUTO: u32 = 1 << 14;
pub const ASYNC_DIO: u32 = 1 << 15;
pub const PARALLEL_DIROPS: u32 = 1 << 18;
pub const MAX_PAGES: u32 = 1 << 22;
pub const CACHE_SYMLINKS: u32 = 1 << 23;

/// The request and the reply have a second word of flags.
pub const INIT_EXT: u32 = 1 << 30;
/// In the second word. Files that bypass the page cache can still be mapped.
pub const DIRECT_IO_ALLOW_MMAP: u32 = 1 << 4;

/// A write names the table of descriptors that it came through.
pub const WRITE_LOCKOWNER: u32 = 1 << 1;
pub const FOPEN_DIRECT_IO: u32 = 1 << 0;
pub const FOPEN_KEEP_CACHE: u32 = 1 << 1;
pub const FOPEN_PARALLEL_DIRECT_WRITES: u32 = 1 << 6;

pub const SET_MODE: u32 = 1 << 0;
pub const SET_UID: u32 = 1 << 1;
pub const SET_GID: u32 = 1 << 2;
pub const SET_SIZE: u32 = 1 << 3;
pub const SET_ATIME: u32 = 1 << 4;
pub const SET_MTIME: u32 = 1 << 5;
pub const SET_FH: u32 = 1 << 6;
pub const SET_ATIME_NOW: u32 = 1 << 7;
pub const SET_MTIME_NOW: u32 = 1 << 8;

/// Notifications carry these in the place of an error.
pub const NOTIFY_INVAL_INODE: i32 = 2;
pub const NOTIFY_INVAL_ENTRY: i32 = 3;

pub const HEADER_OUT: usize = 16;
/// Room for the headers of a write request in front of its data.
pub const WRITE_OVERHEAD: usize = 4096;

pub type Answer<T> = Result<T, Errno>;

/// One request from the kernel.
#[derive(Debug, Clone)]
pub struct Request {
    pub opcode: u32,
    pub unique: u64,
    pub node: u64,
    pub uid: u32,
    pub gid: u32,
    pub pid: u32,
    pub body: Body,
}

impl Request {
    /// `None` for a message that is not a complete request.
    pub fn parse(message: Bytes) -> Option<Self> {
        let mut body = Body(message);
        let total = body.0.len();
        let len = body.u32().ok()? as usize;
        let request = Self {
            opcode: body.u32().ok()?,
            unique: body.u64().ok()?,
            node: body.u64().ok()?,
            uid: body.u32().ok()?,
            gid: body.u32().ok()?,
            pid: body.u32().ok()?,
            body: Body(Bytes::new()),
        };
        // No extension is negotiated, so the rest of the header is zero.
        body.skip(4).ok()?;
        (len == total).then_some(Self { body, ..request })
    }
}

/// The arguments of a request. Reading past the end means that the kernel
/// speaks another protocol, which is reported as `EPROTO`.
#[derive(Debug, Clone)]
pub struct Body(pub Bytes);

impl Body {
    pub fn skip(&mut self, len: usize) -> Answer<()> {
        self.take(len).map(|_| ())
    }

    pub fn take(&mut self, len: usize) -> Answer<Bytes> {
        if len > self.0.len() {
            return Err(Errno::PROTO);
        }
        Ok(self.0.split_to(len))
    }

    pub fn u32(&mut self) -> Answer<u32> {
        let bytes = self.take(4)?;
        Ok(u32::from_ne_bytes(bytes[..].try_into().expect("4 bytes")))
    }

    pub fn u64(&mut self) -> Answer<u64> {
        let bytes = self.take(8)?;
        Ok(u64::from_ne_bytes(bytes[..].try_into().expect("8 bytes")))
    }

    /// A string that ends with a zero byte.
    pub fn name(&mut self) -> Answer<Bytes> {
        let end = self.0.iter().position(|&byte| byte == 0);
        let name = self.take(end.ok_or(Errno::PROTO)?)?;
        self.skip(1)?;
        Ok(name)
    }
}

/// The changes that a `SETATTR` asks for.
#[derive(Debug, Default)]
pub struct Change {
    /// The open file that the change of the size goes through.
    pub handle: Option<u64>,
    pub size: Option<u64>,
    /// Microseconds. `Some(None)` is the present time.
    pub accessed: Option<Option<i64>>,
    pub modified: Option<Option<i64>>,
    pub mode: Option<u32>,
    pub uid: Option<Uid>,
    pub gid: Option<Gid>,
}

impl Change {
    pub fn read(mut body: Body) -> Answer<Self> {
        let valid = body.u32()?;
        let has = |bit| valid & bit != 0;
        body.skip(4)?;
        let handle = body.u64()?;
        let size = body.u64()?;
        body.skip(8)?;
        let seconds = [body.u64()?, body.u64()?];
        body.skip(8)?;
        let nanos = [body.u32()?, body.u32()?];
        body.skip(4)?;
        let mode = body.u32()?;
        body.skip(4)?;
        let (uid, gid) = (body.u32()?, body.u32()?);
        let time =
            |bit, now, n: usize| has(bit).then(|| (!has(now)).then(|| join(seconds[n], nanos[n])));
        Ok(Self {
            handle: has(SET_FH).then_some(handle),
            size: has(SET_SIZE).then_some(size),
            accessed: time(SET_ATIME, SET_ATIME_NOW, 0),
            modified: time(SET_MTIME, SET_MTIME_NOW, 1),
            mode: has(SET_MODE).then_some(mode),
            uid: has(SET_UID).then_some(Uid(uid)),
            gid: has(SET_GID).then_some(Gid(gid)),
        })
    }
}

/// Node IDs start at one, for the root. Inode IDs start at zero.
pub fn node_id(inode: threefs_core::InodeId) -> u64 {
    inode.get().wrapping_add(1)
}

pub fn inode_id(node: u64) -> threefs_core::InodeId {
    threefs_core::InodeId(node.wrapping_sub(1))
}

pub fn file_type(kind: EntryKind) -> u32 {
    match kind {
        EntryKind::Fifo => 0o010_000,
        EntryKind::Directory => 0o040_000,
        EntryKind::File => 0o100_000,
        EntryKind::Symlink => 0o120_000,
        EntryKind::Socket => 0o140_000,
    }
}

/// Seconds and nanoseconds, also before 1970.
fn split(micros: i64) -> (u64, u32) {
    let seconds = micros.div_euclid(1_000_000);
    let nanos = micros.rem_euclid(1_000_000) * 1000;
    (seconds as u64, nanos as u32)
}

fn join(seconds: u64, nanos: u32) -> i64 {
    (seconds as i64)
        .saturating_mul(1_000_000)
        .saturating_add(i64::from(nanos / 1000))
}

pub fn put_attributes(out: &mut BytesMut, inode: &Inode) {
    let (size, block) = match &inode.data {
        InodeData::File(file) => (file.length, file.layout.chunk_size),
        InodeData::Symlink(target) => (target.len() as u64, 4096),
        _ => (0, 4096),
    };
    let times = [inode.accessed, inode.modified, inode.changed].map(split);
    out.put_u64_ne(node_id(inode.id));
    out.put_u64_ne(size);
    out.put_u64_ne(size.div_ceil(512));
    for (seconds, _) in times {
        out.put_u64_ne(seconds);
    }
    for (_, nanos) in times {
        out.put_u32_ne(nanos);
    }
    out.put_u32_ne(file_type(inode.kind()) | inode.acl.mode);
    out.put_u32_ne(inode.links);
    out.put_u32_ne(inode.acl.uid.get());
    out.put_u32_ne(inode.acl.gid.get());
    out.put_u32_ne(0); // rdev
    out.put_u32_ne(block);
    out.put_u32_ne(0); // flags
}

/// Append a directory record, or return false if it does not fit.
pub fn put_dirent(
    out: &mut BytesMut,
    limit: usize,
    entry: Option<&[u8]>,
    node: u64,
    next: u64,
    kind: EntryKind,
    name: &[u8],
) -> bool {
    let entry = entry.unwrap_or_default();
    let len = (entry.len() + 24 + name.len()).next_multiple_of(8);
    if out.len() + len > limit {
        return false;
    }
    let end = out.len() + len;
    out.put_slice(entry);
    out.put_u64_ne(node);
    out.put_u64_ne(next);
    out.put_u32_ne(name.len() as u32);
    out.put_u32_ne(file_type(kind) >> 12);
    out.put_slice(name);
    out.resize(end, 0);
    true
}
