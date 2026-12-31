//! Whole batches of reads and writes from other programs on this machine,
//! without a system call for each.
//!
//! A program connects to a local socket of the mount. It passes an open file,
//! whose descriptor proves its rights, and a memory file of its own. From then
//! on one message carries many reads or writes between the two, and one
//! message answers all of them.
//!
//! The mount never maps the memory of a program. It copies with `pread` and
//! `pwrite`, so a program that shrinks its memory gets an error, and nothing
//! happens to the mount or to others.
//!
//! The format is in `docs/FILE_CLIENT.md`. [`Batches`] is a client for Rust.

use std::collections::{HashMap, VecDeque};
use std::fs::File as OsFile;
use std::io::{self, ErrorKind, IoSlice, IoSliceMut};
use std::mem::MaybeUninit;
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use rustix::fs::{OFlags, fcntl_get_seals, fcntl_getfl};
use rustix::io::Errno;
use rustix::net::{
    AddressFamily, RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, ReturnFlags,
    SendAncillaryBuffer, SendAncillaryMessage, SendFlags, SocketAddrUnix, SocketFlags, SocketType,
};
use threefs_core::{Gid, InodeId, Uid, UserInfo};
use threefs_proto::services::{MetaService, PathAt};
use tokio::io::Interest;
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinSet;

use super::blobs::is_blob;
use super::ops::{Filesystem, access, errno};
use super::wire::{Answer, inode_id};
use crate::store::{FileStore, Task, join_all};
use crate::{File, OpenOptions, ReadAt};

const ADD_FILE: u32 = 1;
const REMOVE_FILE: u32 = 2;
const ADD_MEMORY: u32 = 3;
const REMOVE_MEMORY: u32 = 4;
const READ: u32 = 5;
const WRITE: u32 = 6;
const SYNC: u32 = 7;

const HEADER: usize = 16;
const ENTRY: usize = 32;
/// Most reads or writes in one message.
pub const MAX_BATCH: usize = 4096;
/// Most bytes that one message can ask to move.
pub const MAX_BATCH_BYTES: u64 = 64 << 20;
/// Memory that the batches of one connection can take at the same time. The
/// next message waits for it.
const BUDGET: usize = 256 << 20;
/// What a read or write costs beside its data.
const OVERHEAD: u64 = 512;
/// Reads that travel together. Larger batches are cut, to use more processors.
const TOGETHER: usize = 256;
const MAX_FILES: usize = 1 << 16;
const MAX_MEMORIES: usize = 256;

/// The tag of calls that are not batches.
const MANAGE: u64 = u64::MAX;

/// One read or write. `offset` is the place in the file, `at` the place in
/// the memory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Transfer {
    pub file: u32,
    pub memory: u32,
    pub at: u64,
    pub offset: u64,
    pub len: u64,
}

/// Answer to one message.
#[derive(Debug)]
pub struct Completion {
    pub tag: u64,
    /// The length of each read or write, or what went wrong with it.
    pub results: Vec<io::Result<u64>>,
}

fn socket(flags: SocketFlags) -> io::Result<OwnedFd> {
    let flags = flags | SocketFlags::CLOEXEC;
    let kind = SocketType::SEQPACKET;
    Ok(rustix::net::socket_with(
        AddressFamily::UNIX,
        kind,
        flags,
        None,
    )?)
}

/// The next message and the descriptor that came with it. No bytes mean that
/// the other side is gone.
fn receive(socket: BorrowedFd<'_>, buffer: &mut [u8]) -> io::Result<(usize, Option<OwnedFd>)> {
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut control = RecvAncillaryBuffer::new(&mut space);
    let mut parts = [IoSliceMut::new(buffer)];
    let flags = RecvFlags::CMSG_CLOEXEC;
    let message = rustix::io::retry_on_intr(|| {
        rustix::net::recvmsg(socket, &mut parts, &mut control, flags)
    })?;
    let mut passed = None;
    for part in control.drain() {
        if let RecvAncillaryMessage::ScmRights(files) = part {
            passed = files.last().or(passed);
        }
    }
    if message.flags.contains(ReturnFlags::TRUNC) {
        return Err(Errno::MSGSIZE.into());
    }
    Ok((message.bytes, passed))
}

fn send(socket: BorrowedFd<'_>, message: &[u8], pass: Option<BorrowedFd<'_>>) -> io::Result<()> {
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut control = SendAncillaryBuffer::new(&mut space);
    let files = pass.map(|file| [file]);
    if let Some(files) = &files {
        control.push(SendAncillaryMessage::ScmRights(files));
    }
    let parts = [IoSlice::new(message)];
    let flags = SendFlags::NOSIGNAL;
    rustix::io::retry_on_intr(|| rustix::net::sendmsg(socket, &parts, &mut control, flags))?;
    Ok(())
}

/// Listens until it is told to stop.
pub(super) struct Listener {
    /// Of whole messages, although Tokio has no type of its own for that.
    socket: UnixListener,
    path: PathBuf,
}

impl Listener {
    /// Everyone may connect. What a program can do depends on the files that
    /// it passes.
    pub fn bind(path: &Path) -> io::Result<Self> {
        let address = SocketAddrUnix::new(path)?;
        let socket = socket(SocketFlags::NONBLOCK)?;
        match rustix::net::bind(&socket, &address) {
            Err(Errno::ADDRINUSE) if is_abandoned(path)? => {
                std::fs::remove_file(path)?;
                rustix::net::bind(&socket, &address)?;
            }
            result => result?,
        }
        let everyone = std::os::unix::fs::PermissionsExt::from_mode(0o666);
        std::fs::set_permissions(path, everyone)?;
        rustix::net::listen(&socket, 128)?;
        Ok(Self {
            socket: UnixListener::from_std(socket.into())?,
            path: path.to_owned(),
        })
    }

    /// `device` is the number of the mounted file system.
    pub async fn serve<M, S>(
        self,
        filesystem: Arc<Filesystem<M, S>>,
        device: u64,
        mut stop: watch::Receiver<bool>,
    ) where
        M: MetaService + Send + Sync + 'static,
        S: FileStore + 'static,
    {
        let mut connections = JoinSet::new();
        loop {
            let accepted = tokio::select! {
                _ = stop.wait_for(|stop| *stop) => break,
                Some(_) = connections.join_next() => continue,
                accepted = self.socket.accept() => accepted,
            };
            match accepted {
                Ok((socket, _)) => {
                    let connection = Connection {
                        filesystem: filesystem.clone(),
                        socket: Arc::new(socket),
                        device,
                        files: HashMap::new(),
                        memories: HashMap::new(),
                        next: 0,
                    };
                    connections.spawn(connection.run(stop.clone()));
                }
                // Out of descriptors, or a caller that is gone again.
                Err(_) => tokio::time::sleep(std::time::Duration::from_millis(50)).await,
            }
        }
        while connections.join_next().await.is_some() {}
    }
}

impl Drop for Listener {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Whether this is a socket that nobody listens on.
fn is_abandoned(path: &Path) -> io::Result<bool> {
    let probe = socket(SocketFlags::NONBLOCK)?;
    let result = rustix::net::connect(&probe, &SocketAddrUnix::new(path)?);
    // The kernel answers the same for a file that is no socket.
    let kind = std::fs::symlink_metadata(path)?.file_type();
    let is_socket = std::os::unix::fs::FileTypeExt::is_socket(&kind);
    Ok(is_socket && result == Err(Errno::CONNREFUSED))
}

struct Memory {
    file: OsFile,
    len: u64,
}

impl Memory {
    /// Only files in memory. Copying to or from anything else could take
    /// forever.
    fn new(file: OsFile) -> Answer<Self> {
        fcntl_get_seals(&file).map_err(|_| Errno::OPNOTSUPP)?;
        let flags = fcntl_getfl(&file)?;
        if flags & OFlags::ACCMODE != OFlags::RDWR || flags.contains(OFlags::APPEND) {
            return Err(Errno::ACCESS);
        }
        let len = file.metadata().map_err(from_io)?.len();
        Ok(Self { file, len })
    }
}

fn from_io(error: io::Error) -> Errno {
    Errno::from_io_error(&error).unwrap_or(Errno::IO)
}

/// Which file of the mount this is, and how it is open.
fn identify(file: &OsFile, device: u64) -> Answer<(InodeId, u32)> {
    let flags = fcntl_getfl(file)?;
    // Such a descriptor proves no right to the contents.
    if flags.contains(OFlags::PATH) {
        return Err(Errno::BADF);
    }
    let found = file.metadata().map_err(from_io)?;
    if found.dev() != device {
        return Err(Errno::XDEV);
    }
    if !found.is_file() {
        return Err(Errno::INVAL);
    }
    // Files in a directory of blobs are not made of chunks that can change.
    if is_blob(found.ino()) {
        return Err(Errno::OPNOTSUPP);
    }
    Ok((inode_id(found.ino()), flags.bits()))
}

struct Header {
    op: u32,
    value: u32,
    tag: u64,
}

fn parse(mut message: &[u8]) -> Option<(Header, Vec<Transfer>)> {
    if message.len() < HEADER {
        return None;
    }
    let header = Header {
        op: message.get_u32_ne(),
        value: message.get_u32_ne(),
        tag: message.get_u64_ne(),
    };
    let count = match header.op {
        READ | WRITE => header.value as usize,
        _ => 0,
    };
    if count > MAX_BATCH || message.len() != count * ENTRY {
        return None;
    }
    let transfer = |_| Transfer {
        file: message.get_u32_ne(),
        memory: message.get_u32_ne(),
        at: message.get_u64_ne(),
        offset: message.get_u64_ne(),
        len: message.get_u64_ne(),
    };
    Some((header, (0..count).map(transfer).collect()))
}

fn compose(op: u32, value: u32, tag: u64, transfers: &[Transfer]) -> Bytes {
    let mut out = BytesMut::with_capacity(HEADER + transfers.len() * ENTRY);
    out.put_u32_ne(op);
    out.put_u32_ne(value);
    out.put_u64_ne(tag);
    for transfer in transfers {
        out.put_u32_ne(transfer.file);
        out.put_u32_ne(transfer.memory);
        out.put_u64_ne(transfer.at);
        out.put_u64_ne(transfer.offset);
        out.put_u64_ne(transfer.len);
    }
    out.freeze()
}

/// The outcome of one read or write, as a length or a negative error number.
fn number(result: Answer<u64>) -> i64 {
    match result {
        Ok(len) => len as i64,
        Err(errno) => -i64::from(errno.raw_os_error()),
    }
}

async fn reply(socket: &UnixStream, tag: u64, results: &[i64]) -> io::Result<()> {
    let mut out = BytesMut::with_capacity(HEADER + results.len() * 8);
    out.put_u64_ne(tag);
    out.put_u64_ne(results.len() as u64);
    for result in results {
        out.put_i64_ne(*result);
    }
    loop {
        socket.writable().await?;
        match socket.try_io(Interest::WRITABLE, || send(socket.as_fd(), &out, None)) {
            Err(error) if error.kind() == ErrorKind::WouldBlock => {}
            sent => return sent,
        }
    }
}

struct Open<M: MetaService + Send, S: FileStore> {
    file: Arc<File<M, S>>,
    handle: u64,
}

struct Connection<M: MetaService + Send, S: FileStore> {
    filesystem: Arc<Filesystem<M, S>>,
    socket: Arc<UnixStream>,
    device: u64,
    files: HashMap<u32, Open<M, S>>,
    memories: HashMap<u32, Arc<Memory>>,
    next: u32,
}

/// A read or write whose file and memory are known.
struct Ready<M: MetaService + Send, S: FileStore> {
    /// Position in the batch.
    index: usize,
    file: Arc<File<M, S>>,
    memory: Arc<Memory>,
    transfer: Transfer,
}

impl<M, S> Connection<M, S>
where
    M: MetaService + Send + Sync + 'static,
    S: FileStore + 'static,
{
    async fn run(mut self, mut stop: watch::Receiver<bool>) {
        let mut batches = JoinSet::new();
        let socket = self.socket.clone();
        let end = || rustix::net::shutdown(&*socket, rustix::net::Shutdown::Both);
        {
            // Errors here mean that the other side is gone or breaks the rules.
            let mut listen = std::pin::pin!(self.listen(&mut batches));
            let stopped = tokio::select! {
                _ = &mut listen => false,
                _ = stop.wait_for(|stop| *stop) => true,
            };
            if stopped {
                let _ = end();
                let _ = listen.await;
            }
        }
        // Nobody waits to send an answer any more.
        let _ = end();
        // Writes that began take effect as a whole.
        while batches.join_next().await.is_some() {}
        for open in std::mem::take(&mut self.files).into_values() {
            let _ = self.filesystem.release_handle(open.handle).await;
        }
    }

    async fn listen(&mut self, batches: &mut JoinSet<()>) -> io::Result<()> {
        let budget = Arc::new(Semaphore::new(BUDGET));
        let mut buffer = vec![0; HEADER + MAX_BATCH * ENTRY];
        loop {
            while batches.try_join_next().is_some() {}
            self.socket.readable().await?;
            let next = || receive(self.socket.as_fd(), &mut buffer);
            let (len, passed) = match self.socket.try_io(Interest::READABLE, next) {
                Err(error) if error.kind() == ErrorKind::WouldBlock => continue,
                received => received?,
            };
            let passed = passed.map(OsFile::from);
            let parsed = parse(&buffer[..len]);
            let Some((header, transfers)) = parsed else {
                forget(passed).await;
                return Err(Errno::PROTO.into());
            };
            let single = match header.op {
                READ | WRITE => {
                    forget(passed).await;
                    let bytes = transfers
                        .iter()
                        .try_fold(0_u64, |sum, t| sum.checked_add(t.len));
                    let bytes = bytes.filter(|bytes| *bytes <= MAX_BATCH_BYTES);
                    let Some(bytes) = bytes else {
                        let refused = vec![number(Err(Errno::MSGSIZE)); transfers.len()];
                        reply(&self.socket, header.tag, &refused).await?;
                        continue;
                    };
                    let cost = bytes + OVERHEAD * transfers.len() as u64;
                    let permit = budget.clone().acquire_many_owned(cost as u32).await;
                    let permit = permit.expect("never closed");
                    let batch = self.batch(header.op == WRITE, transfers);
                    let (socket, tag) = (self.socket.clone(), header.tag);
                    batches.spawn(async move {
                        let results = batch.await;
                        drop(permit);
                        let _ = reply(&socket, tag, &results).await;
                    });
                    continue;
                }
                ADD_FILE => self.add_file(passed).await,
                ADD_MEMORY => self.add_memory(passed).await,
                other => {
                    forget(passed).await;
                    self.manage(other, header.value).await
                }
            };
            reply(&self.socket, header.tag, &[number(single)]).await?;
        }
    }

    async fn manage(&mut self, op: u32, id: u32) -> Answer<u64> {
        match op {
            REMOVE_FILE => {
                let open = self.files.remove(&id).ok_or(Errno::BADF)?;
                self.filesystem.release_handle(open.handle).await?;
            }
            REMOVE_MEMORY => {
                self.memories.remove(&id).ok_or(Errno::BADF)?;
            }
            SYNC => {
                let open = self.files.get(&id).ok_or(Errno::BADF)?;
                open.file.sync().await.map_err(errno)?;
            }
            _ => return Err(Errno::INVAL),
        }
        Ok(0)
    }

    fn number(&mut self) -> u32 {
        loop {
            self.next = self.next.wrapping_add(1);
            if !self.files.contains_key(&self.next) && !self.memories.contains_key(&self.next) {
                return self.next;
            }
        }
    }

    /// The file is opened once more, so that the program can close its own
    /// descriptor. The right to do so comes from that descriptor, even if the
    /// permissions of the file have changed.
    async fn add_file(&mut self, passed: Option<OsFile>) -> Answer<u64> {
        let passed = passed.ok_or(Errno::BADF)?;
        if self.files.len() >= MAX_FILES {
            forget(Some(passed)).await;
            return Err(Errno::MFILE);
        }
        let device = self.device;
        // Asks this mount, and so must not hold up its tasks.
        let found = tokio::task::spawn_blocking(move || identify(&passed, device));
        let (inode, flags) = found.await.expect("no panic")?;
        let root = UserInfo {
            uid: Uid(0),
            gid: Gid(0),
            groups: Vec::new(),
        };
        let options = OpenOptions::new(access(flags)?);
        let path = PathAt::inode(inode);
        let (_, handle) = self.filesystem.open(&root, path, options).await?;
        let file = self.filesystem.file(handle)?;
        let id = self.number();
        self.files.insert(id, Open { file, handle });
        Ok(id.into())
    }

    async fn add_memory(&mut self, passed: Option<OsFile>) -> Answer<u64> {
        let passed = passed.ok_or(Errno::BADF)?;
        if self.memories.len() >= MAX_MEMORIES {
            forget(Some(passed)).await;
            return Err(Errno::MFILE);
        }
        let memory = tokio::task::spawn_blocking(move || Memory::new(passed));
        let memory = memory.await.expect("no panic")?;
        let id = self.number();
        self.memories.insert(id, Arc::new(memory));
        Ok(id.into())
    }

    fn find(&self, index: usize, transfer: Transfer) -> Answer<Ready<M, S>> {
        let open = self.files.get(&transfer.file).ok_or(Errno::BADF)?;
        let memory = self.memories.get(&transfer.memory).ok_or(Errno::BADF)?;
        let end = transfer.at.checked_add(transfer.len);
        if end.is_none_or(|end| end > memory.len) {
            return Err(Errno::FAULT);
        }
        Ok(Ready {
            index,
            file: open.file.clone(),
            memory: memory.clone(),
            transfer,
        })
    }

    fn batch(
        &self,
        writes: bool,
        transfers: Vec<Transfer>,
    ) -> impl Future<Output = Vec<i64>> + Send + 'static {
        let mut results = vec![0; transfers.len()];
        let mut ready = Vec::with_capacity(transfers.len());
        for (index, transfer) in transfers.into_iter().enumerate() {
            match self.find(index, transfer) {
                Ok(found) => ready.push(found),
                Err(errno) => results[index] = number(Err(errno)),
            }
        }
        let filesystem = self.filesystem.clone();
        async move {
            let mut parts = JoinSet::new();
            while !ready.is_empty() {
                let rest = ready.split_off(ready.len().min(TOGETHER));
                let part = std::mem::replace(&mut ready, rest);
                let filesystem = filesystem.clone();
                parts.spawn(async move {
                    if writes {
                        write(&filesystem, part).await
                    } else {
                        read(&filesystem, part).await
                    }
                });
            }
            while let Some(part) = parts.join_next().await {
                for (index, result) in part.expect("no panic") {
                    results[index] = number(result);
                }
            }
            results
        }
    }
}

/// Closing a file of this mount waits for the mount itself.
async fn forget(file: Option<OsFile>) {
    if let Some(file) = file {
        let _ = tokio::task::spawn_blocking(move || drop(file)).await;
    }
}

async fn read<M, S>(
    filesystem: &Filesystem<M, S>,
    part: Vec<Ready<M, S>>,
) -> Vec<(usize, Answer<u64>)>
where
    M: MetaService + Send + Sync + 'static,
    S: FileStore + 'static,
{
    let reads: Vec<_> = part
        .iter()
        .map(|ready| ReadAt {
            file: &ready.file,
            offset: ready.transfer.offset,
            len: ready.transfer.len as usize,
        })
        .collect();
    let answers = filesystem.fs.read_many(&reads).await;
    let finish = |(ready, answer): (&Ready<M, S>, threefs_core::Result<Bytes>)| {
        let result = answer.map_err(errno).and_then(|data| {
            let written = ready.memory.file.write_all_at(&data, ready.transfer.at);
            written.map_err(from_io)?;
            Ok(data.len() as u64)
        });
        (ready.index, result)
    };
    part.iter().zip(answers).map(finish).collect()
}

async fn write<M, S>(
    filesystem: &Filesystem<M, S>,
    part: Vec<Ready<M, S>>,
) -> Vec<(usize, Answer<u64>)>
where
    M: MetaService + Send + Sync + 'static,
    S: FileStore + 'static,
{
    let mut writes: Vec<Task<'_, _>> = Vec::with_capacity(part.len());
    for ready in &part {
        writes.push(Box::pin(async move {
            let mut data = BytesMut::zeroed(ready.transfer.len as usize);
            let filled = ready
                .memory
                .file
                .read_exact_at(&mut data, ready.transfer.at);
            filled.map_err(|error| match error.kind() {
                ErrorKind::UnexpectedEof => Errno::FAULT,
                _ => from_io(error),
            })?;
            let written = ready.file.write_at(ready.transfer.offset, data.freeze());
            written.await.map_err(errno)?;
            Ok(ready.transfer.len)
        }));
    }
    let results = join_all(TOGETHER, writes).await;
    // The kernel may hold pages from before.
    let mut changed: HashMap<InodeId, (u64, u64)> = HashMap::new();
    for ready in &part {
        let Transfer { offset, len, .. } = ready.transfer;
        let range = changed.entry(ready.file.inode().id).or_insert((offset, 0));
        *range = (range.0.min(offset), range.1.max(offset.saturating_add(len)));
    }
    for (inode, (start, end)) in changed {
        filesystem.renew_range(inode, start, end - start).await;
    }
    let index = |(ready, result): (&Ready<M, S>, _)| (ready.index, result);
    part.iter().zip(results).map(index).collect()
}

/// A program's side of the socket. For Rust programs that cannot be clients of
/// the cluster themselves, which would be faster still.
///
/// One thread uses it at a time. Several connections do not disturb each other.
#[derive(Debug)]
pub struct Batches {
    socket: OwnedFd,
    buffer: Vec<u8>,
    /// Answers to batches that came while waiting for another one.
    early: VecDeque<Completion>,
    under_way: usize,
}

impl Batches {
    pub fn connect(path: &Path) -> io::Result<Self> {
        let socket = socket(SocketFlags::empty())?;
        rustix::net::connect(&socket, &SocketAddrUnix::new(path)?)?;
        Ok(Self {
            socket,
            buffer: vec![0; HEADER + MAX_BATCH * 8],
            early: VecDeque::new(),
            under_way: 0,
        })
    }

    /// Memory to share, all zero. Other languages can map such a file.
    pub fn memory(len: u64) -> io::Result<OsFile> {
        let flags = rustix::fs::MemfdFlags::CLOEXEC;
        let file = OsFile::from(rustix::fs::memfd_create("3fsrs-batches", flags)?);
        file.set_len(len)?;
        Ok(file)
    }

    /// Use an open file of the mount. It can be closed afterwards. Reads and
    /// writes here are allowed as far as this descriptor allows them.
    pub fn add_file(&mut self, file: &OsFile) -> io::Result<u32> {
        self.manage(ADD_FILE, 0, Some(file.as_fd()))
    }

    /// Finish the work with a file and publish its length.
    pub fn remove_file(&mut self, file: u32) -> io::Result<()> {
        self.manage(REMOVE_FILE, file, None).map(drop)
    }

    /// Use a file in memory with its current length.
    pub fn add_memory(&mut self, memory: &OsFile) -> io::Result<u32> {
        self.manage(ADD_MEMORY, 0, Some(memory.as_fd()))
    }

    pub fn remove_memory(&mut self, memory: u32) -> io::Result<()> {
        self.manage(REMOVE_MEMORY, memory, None).map(drop)
    }

    /// Publish the length of a file. Its data is durable already.
    pub fn sync(&mut self, file: u32) -> io::Result<()> {
        self.manage(SYNC, file, None).map(drop)
    }

    /// Start to read from files into memory. At most [`MAX_BATCH`] at once. The
    /// largest tag is reserved.
    pub fn read(&mut self, tag: u64, transfers: &[Transfer]) -> io::Result<()> {
        self.submit(READ, tag, transfers)
    }

    /// Start to write from memory to files. The memory must not change until
    /// the batch is complete. Its writes happen in any order.
    pub fn write(&mut self, tag: u64, transfers: &[Transfer]) -> io::Result<()> {
        self.submit(WRITE, tag, transfers)
    }

    fn submit(&mut self, op: u32, tag: u64, transfers: &[Transfer]) -> io::Result<()> {
        if transfers.len() > MAX_BATCH {
            return Err(Errno::MSGSIZE.into());
        }
        if tag == MANAGE {
            return Err(ErrorKind::InvalidInput.into());
        }
        let message = compose(op, transfers.len() as u32, tag, transfers);
        send(self.socket.as_fd(), &message, None)?;
        self.under_way += 1;
        Ok(())
    }

    /// The next completed batch, in any order. `None` if none is under way.
    pub fn wait(&mut self) -> io::Result<Option<Completion>> {
        if self.early.is_empty() && self.under_way == 0 {
            return Ok(None);
        }
        let done = match self.early.pop_front() {
            Some(done) => done,
            None => self.next()?,
        };
        self.under_way -= 1;
        Ok(Some(done))
    }

    fn next(&mut self) -> io::Result<Completion> {
        let (len, _) = receive(self.socket.as_fd(), &mut self.buffer)?;
        if len == 0 {
            return Err(ErrorKind::ConnectionReset.into());
        }
        let mut answer = &self.buffer[..len];
        if len < HEADER || len % 8 != 0 {
            return Err(ErrorKind::InvalidData.into());
        }
        let tag = answer.get_u64_ne();
        if answer.get_u64_ne() != answer.len() as u64 / 8 {
            return Err(ErrorKind::InvalidData.into());
        }
        let result = |bytes: &[u8; 8]| {
            let value = i64::from_ne_bytes(*bytes);
            u64::try_from(value).map_err(|_| io::Error::from_raw_os_error(-value as i32))
        };
        Ok(Completion {
            tag,
            results: answer.as_chunks().0.iter().map(result).collect(),
        })
    }

    fn manage(&mut self, op: u32, id: u32, pass: Option<BorrowedFd<'_>>) -> io::Result<u32> {
        send(self.socket.as_fd(), &compose(op, id, MANAGE, &[]), pass)?;
        loop {
            let mut done = self.next()?;
            if done.tag == MANAGE {
                let result = done.results.pop().ok_or(ErrorKind::InvalidData)?;
                return Ok(result? as u32);
            }
            self.early.push_back(done);
        }
    }
}
