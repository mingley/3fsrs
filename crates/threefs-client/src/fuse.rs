//! A cluster as a mounted file system, through Linux `/dev/fuse`.
//!
//! This speaks the kernel protocol directly, without libfuse. A few threads
//! read requests. Each request then runs as its own task, so a slow one holds
//! up nothing else. Node numbers are derived from inode IDs, which are never
//! reused. The kernel can forget and ask again without any table here. Only
//! directories of blobs need one.
//!
//! Closing a file publishes its length. A process on another machine that
//! opens the file afterwards sees all of its data. Attributes and names can
//! be out of date by the times in [`MountOptions`].

mod blobs;
mod extras;
mod ops;
mod socket;
mod wire;

use std::ffi::CString;
use std::fs::File;
use std::io::{self, IoSlice, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use rustix::io::Errno;
use rustix::mount::{MountFlags, UnmountFlags};
use threefs_core::Result;
use threefs_proto::services::MetaService;
use tokio::sync::{mpsc, watch};

use crate::FsClient;
use crate::store::FileStore;
use ops::Filesystem;
use socket::Listener;
pub use socket::{Batches, Completion, MAX_BATCH, MAX_BATCH_BYTES, Transfer};
use wire::{Request, WRITE_OVERHEAD};

/// Largest read or write in one request. The kernel's own limit.
const MAX_TRANSFER: usize = 1 << 20;
/// Smaller requests are copied out of the read buffer to reuse it.
const COPY_LIMIT: usize = 64 << 10;

#[derive(Debug, Clone)]
pub struct MountOptions {
    /// How long the kernel may use a name without asking again.
    pub entry_timeout: Duration,
    /// How long the kernel may use attributes without asking again.
    pub attribute_timeout: Duration,
    /// How long the kernel may remember that a name does not exist.
    pub negative_timeout: Duration,
    /// Let other users than the one who mounts see the files. The usual
    /// permission checks apply to them.
    pub allow_other: bool,
    pub read_only: bool,
    /// Bypass the page cache. Every read and write goes to storage.
    pub direct_io: bool,
    /// How far the kernel reads ahead of a sequential reader, in bytes. Its
    /// own default of 128 KiB leaves most of the storage idle. Setting it
    /// needs a writable `/sys`. Otherwise the default stays.
    pub readahead: u64,
    /// Threads that read requests from the kernel.
    pub threads: usize,
    /// Where to listen for programs that use [`Batches`].
    pub socket: Option<PathBuf>,
}

impl Default for MountOptions {
    fn default() -> Self {
        Self {
            entry_timeout: Duration::from_secs(1),
            attribute_timeout: Duration::from_secs(1),
            negative_timeout: Duration::ZERO,
            allow_other: true,
            read_only: false,
            direct_io: false,
            readahead: 4 << 20,
            threads: 4,
            socket: None,
        }
    }
}

/// A mounted file system. Dropping it detaches the mount and leaves files that
/// are still open to the client's background work. Prefer [`Self::unmount`].
pub struct Mount {
    path: PathBuf,
    mounted: bool,
    readers: Vec<JoinHandle<io::Result<()>>>,
    /// Yields `None` once all requests are done.
    pending: mpsc::Receiver<()>,
    /// Ends the service for batches, also when it is dropped.
    stop: watch::Sender<bool>,
    batches: Option<tokio::task::JoinHandle<()>>,
}

impl Mount {
    /// Mount on an existing directory. Needs root, or `CAP_SYS_ADMIN`, and a
    /// Tokio runtime with more than one thread or at least one that does not
    /// block on this file system.
    pub fn new<M, S>(fs: FsClient<M, S>, path: &Path, options: MountOptions) -> Result<Self>
    where
        M: MetaService + Send + Sync + 'static,
        S: FileStore + 'static,
    {
        let path = path.canonicalize()?;
        let listener = options.socket.as_deref().map(Listener::bind).transpose()?;
        let device = File::options().read(true).write(true).open("/dev/fuse")?;
        let mut data = format!(
            "fd={},rootmode=40000,user_id={},group_id={},default_permissions",
            device.as_raw_fd(),
            rustix::process::getuid().as_raw(),
            rustix::process::getgid().as_raw(),
        );
        if options.allow_other {
            data.push_str(",allow_other");
        }
        let data = CString::new(data).expect("no zero byte");
        let mut flags = MountFlags::NOSUID | MountFlags::NODEV;
        if options.read_only {
            flags |= MountFlags::RDONLY;
        }
        rustix::mount::mount("3fsrs", &path, "fuse.3fsrs", flags, data.as_c_str())
            .map_err(io::Error::from)?;
        let (sender, pending) = mpsc::channel(1);
        let mut mount = Self {
            path,
            mounted: true,
            readers: Vec::new(),
            pending,
            stop: watch::Sender::new(false),
            batches: None,
        };
        let device = Arc::new(device);
        let maps_direct = greet(&device)?;
        let threads = options.threads.max(1);
        let number = device_number(&mount.path);
        if let Some((major, minor)) = number {
            let setting = format!("/sys/class/bdi/{major}:{minor}/read_ahead_kb");
            let _ = std::fs::write(setting, (options.readahead / 1024).to_string());
        }
        let filesystem = Arc::new(Filesystem::new(
            fs,
            options,
            device.clone(),
            mount.path.as_os_str().len(),
            maps_direct,
        ));
        let runtime = tokio::runtime::Handle::current();
        for n in 0..threads {
            let (device, filesystem) = (device.clone(), filesystem.clone());
            let (runtime, sender) = (runtime.clone(), sender.clone());
            let reader = std::thread::Builder::new()
                .name(format!("fuse-{n}"))
                .spawn(move || receive(&device, &filesystem, &runtime, &sender))?;
            mount.readers.push(reader);
        }
        if let Some(listener) = listener {
            let (major, minor) =
                number.ok_or_else(|| io::Error::other("the mount has no device number"))?;
            let number = rustix::fs::makedev(major, minor);
            let service = listener.serve(filesystem, number, mount.stop.subscribe());
            mount.batches = Some(tokio::spawn(service));
        }
        Ok(mount)
    }

    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Wait until someone unmounts the directory and all requests are done.
    pub async fn wait(&mut self) -> Result<()> {
        // The readers hold a sender until the kernel closes the connection.
        while self.pending.recv().await.is_some() {}
        self.mounted = false;
        for reader in self.readers.drain(..) {
            reader.join().expect("a FUSE reader panicked")?;
        }
        self.stop.send_replace(true);
        if let Some(batches) = self.batches.take() {
            batches.await.expect("the service for batches panicked");
        }
        Ok(())
    }

    /// Unmount and wait for the end of all requests. Fails while a file or
    /// directory in it is in use, and can be called again then.
    pub async fn unmount(&mut self) -> Result<()> {
        if self.mounted {
            let path = self.path.clone();
            // Blocks while the kernel flushes files through this process.
            let flags = UnmountFlags::empty();
            let done = tokio::task::spawn_blocking(move || rustix::mount::unmount(path, flags));
            done.await
                .expect("unmount does not panic")
                .map_err(io::Error::from)?;
        }
        self.wait().await
    }
}

impl Drop for Mount {
    fn drop(&mut self) {
        if self.mounted {
            let _ = rustix::mount::unmount(&self.path, UnmountFlags::DETACH);
        }
    }
}

/// Does not touch the mounted directory, which nobody serves yet.
fn device_number(path: &Path) -> Option<(u32, u32)> {
    let table = std::fs::read("/proc/self/mountinfo").ok()?;
    // The last mount on a directory hides the others.
    table.split(|&byte| byte == b'\n').rev().find_map(|line| {
        let mut fields = line.split(|&byte| byte == b' ').skip(2);
        let device = fields.next()?;
        if unescape(fields.nth(1)?) != path.as_os_str().as_bytes() {
            return None;
        }
        let (major, minor) = std::str::from_utf8(device).ok()?.split_once(':')?;
        Some((major.parse().ok()?, minor.parse().ok()?))
    })
}

/// The kernel writes blanks and backslashes as three octal digits.
fn unescape(field: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(field.len());
    let mut rest = field;
    while let Some((&first, tail)) = rest.split_first() {
        let code = tail.first_chunk::<3>().filter(|_| first == b'\\');
        let code = code.and_then(|code| std::str::from_utf8(code).ok());
        if let Some(byte) = code.and_then(|code| u8::from_str_radix(code, 8).ok()) {
            out.push(byte);
            rest = &tail[3..];
        } else {
            out.push(first);
            rest = tail;
        }
    }
    out
}

/// Read one request. `None` after an unmount.
fn next(device: &File, buffer: &mut [u8]) -> io::Result<Option<usize>> {
    let mut device = device;
    loop {
        match device.read(buffer) {
            Ok(len) => return Ok(Some(len)),
            Err(error) => match Errno::from_io_error(&error) {
                // The request was interrupted before anyone read it.
                Some(Errno::NOENT | Errno::INTR | Errno::AGAIN) => {}
                Some(Errno::NODEV) => return Ok(None),
                _ => return Err(error),
            },
        }
    }
}

fn respond(device: &File, unique: u64, answer: &wire::Answer<Bytes>) -> io::Result<()> {
    let (error, body) = match answer {
        Ok(body) => (0, &body[..]),
        Err(errno) => (-errno.raw_os_error(), &[][..]),
    };
    let mut header = BytesMut::with_capacity(wire::HEADER_OUT);
    header.put_u32_ne((wire::HEADER_OUT + body.len()) as u32);
    header.put_i32_ne(error);
    header.put_u64_ne(unique);
    let mut device = device;
    let parts = [IoSlice::new(&header), IoSlice::new(body)];
    let sent = device.write_vectored(&parts[..1 + usize::from(!body.is_empty())]);
    match sent {
        Ok(_) => Ok(()),
        // The caller was killed, or the file system was unmounted.
        Err(error)
            if matches!(
                Errno::from_io_error(&error),
                Some(Errno::NOENT | Errno::NODEV)
            ) =>
        {
            Ok(())
        }
        Err(error) => Err(error),
    }
}

/// Tell the kernel to forget something. It is no error if it did not know.
fn notify(device: &File, code: i32, body: &[u8]) {
    let mut message = BytesMut::with_capacity(wire::HEADER_OUT + body.len());
    message.put_u32_ne((wire::HEADER_OUT + body.len()) as u32);
    message.put_i32_ne(code);
    message.put_u64_ne(0);
    message.extend_from_slice(body);
    let mut device = device;
    let _ = device.write(&message);
}

/// Agree on a protocol version. The kernel sends nothing else before.
/// Returns whether files without page cache can be mapped.
fn greet(device: &File) -> Result<bool> {
    let mut buffer = vec![0; MAX_TRANSFER + WRITE_OVERHEAD];
    loop {
        let len = next(device, &mut buffer)?
            .ok_or_else(|| io::Error::other("unmounted before the first request"))?;
        let request = Request::parse(Bytes::copy_from_slice(&buffer[..len]))
            .filter(|request| request.opcode == wire::INIT)
            .ok_or_else(|| io::Error::other("unexpected first FUSE request"))?;
        let mut body = request.body.clone();
        let fields = (|| Ok([body.u32()?, body.u32()?, body.u32()?, body.u32()?]))();
        let [major, minor, readahead, offered] =
            fields.map_err(|errno: Errno| io::Error::from(errno))?;
        let mut out = BytesMut::with_capacity(64);
        if major > wire::MAJOR {
            // The kernel asks again with this version.
            out.put_u32_ne(wire::MAJOR);
            out.resize(64, 0);
            respond(device, request.unique, &Ok(out.freeze()))?;
            continue;
        }
        if major < wire::MAJOR || minor < wire::MIN_MINOR {
            respond(device, request.unique, &Err(Errno::PROTO))?;
            let message = format!("FUSE protocol {major}.{minor} is too old");
            return Err(io::Error::new(io::ErrorKind::Unsupported, message).into());
        }
        let wanted = wire::ASYNC_READ
            | wire::ATOMIC_O_TRUNC
            | wire::BIG_WRITES
            | wire::IOCTL_DIR
            | wire::AUTO_INVAL_DATA
            | wire::DO_READDIRPLUS
            | wire::READDIRPLUS_AUTO
            | wire::ASYNC_DIO
            | wire::PARALLEL_DIROPS
            | wire::MAX_PAGES
            | wire::CACHE_SYMLINKS
            | wire::INIT_EXT;
        let more = match offered & wire::INIT_EXT {
            0 => 0,
            _ => body.u32().map_err(io::Error::from)? & wire::DIRECT_IO_ALLOW_MMAP,
        };
        out.put_u32_ne(wire::MAJOR);
        out.put_u32_ne(wire::MINOR);
        out.put_u32_ne(readahead);
        out.put_u32_ne(wanted & offered);
        out.put_u16_ne(256); // background requests in flight
        out.put_u16_ne(192); // of them before the device counts as congested
        out.put_u32_ne(MAX_TRANSFER as u32);
        out.put_u32_ne(1000); // nanoseconds per timestamp step
        out.put_u16_ne((MAX_TRANSFER / 4096) as u16);
        out.put_u16_ne(0);
        out.put_u32_ne(more);
        out.resize(64, 0);
        respond(device, request.unique, &Ok(out.freeze()))?;
        return Ok(more != 0);
    }
}

fn receive<M, S>(
    device: &Arc<File>,
    filesystem: &Arc<Filesystem<M, S>>,
    runtime: &tokio::runtime::Handle,
    pending: &mpsc::Sender<()>,
) -> io::Result<()>
where
    M: MetaService + Send + Sync + 'static,
    S: FileStore + 'static,
{
    const SIZE: usize = MAX_TRANSFER + WRITE_OVERHEAD;
    let mut buffer = BytesMut::zeroed(SIZE);
    while let Some(len) = next(device, &mut buffer)? {
        let message = if len <= COPY_LIMIT {
            Bytes::copy_from_slice(&buffer[..len])
        } else {
            // Hand the data on without a copy.
            let mut full = std::mem::replace(&mut buffer, BytesMut::zeroed(SIZE));
            full.truncate(len);
            full.freeze()
        };
        let Some(request) = Request::parse(message) else {
            return Err(io::Error::from(Errno::PROTO));
        };
        if filesystem.needs_no_reply(&request) {
            if request.opcode != wire::INTERRUPT {
                filesystem.forget(&request)?;
            }
            continue;
        }
        let (device, filesystem, pending) = (device.clone(), filesystem.clone(), pending.clone());
        runtime.spawn(async move {
            let _pending = pending;
            let unique = request.unique;
            let answer = filesystem.serve(request).await;
            if let Err(error) = respond(&device, unique, &answer) {
                // An answer that the kernel rejects. Do not leave the caller
                // waiting for another one.
                let errno = Errno::from_io_error(&error).unwrap_or(Errno::IO);
                let _ = respond(&device, unique, &Err(errno));
            }
        });
    }
    Ok(())
}
