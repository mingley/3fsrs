//! Direct reads through io_uring, into registered buffers where allowed.
#![allow(unsafe_code)]

use std::fs::File;
use std::io::{self, ErrorKind};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};

use io_uring::{IoUring, cqueue, opcode, squeue, types};
use tokio::sync::oneshot;

use crate::arena::{Arena, PAGE, Slot};
use crate::reader::Pin;

const WAKE: u64 = u64::MAX;

/// The descriptors a read can use, by their place in `Driver::start`.
pub const DIRECT: usize = 0;
pub const CACHED: usize = 1;

struct Op {
    request: Request,
    done: usize,
}

/// A ring used by one thread. It owns the buffer of every read in flight.
struct Ring {
    io: IoUring,
    ops: Vec<Option<Op>>,
    live: usize,
    wake: Option<OwnedFd>,
    /// Whether the kernel has the buffers registered.
    registered: bool,
    // Declared last: buffers and file outlive the ring that refers to them.
    _files: [File; 2],
    arenas: Vec<Arc<Arena>>,
}

impl Ring {
    /// `file` must be open for direct reads.
    fn new(files: [File; 2], arenas: Vec<Arc<Arena>>, register: bool) -> io::Result<Self> {
        let iovecs: Vec<_> = arenas.iter().flat_map(|a| a.iovecs()).collect();
        // One entry per buffer and one for the wakeup, so the queue never fills.
        let io = IoUring::builder()
            .setup_single_issuer()
            .setup_defer_taskrun()
            .build(iovecs.len() as u32 + 1)?;
        // Registered buffers are locked memory, which is limited for a server
        // that does not run as root. Plain reads are only slightly slower.
        // SAFETY: the arenas outlive the ring, which holds an `Arc` to each.
        let registered = register
            && match unsafe { io.submitter().register_buffers(&iovecs) } {
                Ok(()) => true,
                Err(e) if e.raw_os_error() == Some(libc::ENOMEM) => false,
                Err(e) => return Err(e),
            };
        io.submitter()
            .register_files(&[files[DIRECT].as_raw_fd(), files[CACHED].as_raw_fd()])?;
        Ok(Self {
            io,
            ops: iovecs.iter().map(|_| None).collect(),
            live: 0,
            wake: None,
            registered,
            _files: files,
            arenas,
        })
    }

    /// Return from `wait` whenever another thread writes to `event`.
    fn wake_on(&mut self, event: OwnedFd) {
        self.wake = Some(event);
        self.arm();
    }

    fn arm(&mut self) {
        let fd = types::Fd(self.wake.as_ref().unwrap().as_raw_fd());
        let entry = opcode::PollAdd::new(fd, libc::POLLIN as u32)
            .multi(true)
            .build()
            .user_data(WAKE);
        // SAFETY: polling passes no memory to the kernel.
        unsafe { self.push(&entry) }
    }

    /// # Safety
    /// Memory named by `entry` must stay valid until its completion.
    unsafe fn push(&mut self, entry: &squeue::Entry) {
        // SAFETY: forwarded to the caller.
        unsafe { self.io.submission().push(entry) }.expect("an entry per buffer");
    }

    /// The registration index of a slot. Arenas are registered in order.
    fn index(&self, slot: &Slot) -> usize {
        let mut first = 0;
        for arena in &self.arenas {
            if slot.belongs_to(arena) {
                return first + usize::from(slot.index());
            }
            first += arena.len();
        }
        unreachable!("checked in `Driver::read`")
    }

    /// Queue a read. `wait` submits it.
    fn read(&mut self, request: Request) {
        let index = self.index(&request.slot);
        assert!(self.ops[index].is_none());
        self.ops[index] = Some(Op { request, done: 0 });
        self.live += 1;
        self.start(index);
    }

    fn start(&mut self, index: usize) {
        let Op { request, done } = self.ops[index].as_ref().expect("a queued read");
        // Direct I/O needs whole blocks. The slot has room for the last one.
        let len = request.len.next_multiple_of(PAGE) - done;
        let file = types::Fixed(request.source as u32);
        let to = request.slot.as_ptr().wrapping_add(*done);
        let offset = request.offset + *done as u64;
        let entry = if self.registered {
            opcode::ReadFixed::new(file, to, len as u32, index as u16)
                .offset(offset)
                .build()
        } else {
            opcode::Read::new(file, to, len as u32)
                .offset(offset)
                .build()
        };
        let entry = entry.user_data(index as u64);
        // SAFETY: `ops` keeps the slot until the completion is reaped, and
        // `Drop` waits for every read. `Driver::read` checked that the rounded
        // range lies inside that slot.
        unsafe { self.push(&entry) }
    }

    /// Submit queued reads, wait for a completion or a wakeup, then answer each
    /// finished read.
    fn wait(&mut self) -> io::Result<()> {
        match self.io.submit_and_wait(1) {
            Ok(_) => {}
            Err(e) if matches!(e.raw_os_error(), Some(libc::EINTR | libc::EBUSY)) => {}
            Err(e) => return Err(e),
        }
        while let Some(event) = self.next() {
            if event.user_data() == WAKE {
                if !cqueue::more(event.flags()) {
                    self.arm();
                }
                continue;
            }
            let index = event.user_data() as usize;
            let op = self.ops[index].as_mut().expect("one completion per read");
            let outcome = match event.result() {
                n if n == -libc::EAGAIN || n == -libc::EINTR => None,
                n if n < 0 => Some(Err(io::Error::from_raw_os_error(-n))),
                n => {
                    op.done += n as usize;
                    if op.done >= op.request.len {
                        Some(Ok(()))
                    } else if n == 0 || !op.done.is_multiple_of(PAGE) {
                        // Only the end of the file splits a block.
                        Some(Err(ErrorKind::UnexpectedEof.into()))
                    } else {
                        None
                    }
                }
            };
            let Some(outcome) = outcome else {
                self.start(index);
                continue;
            };
            let Op { request, .. } = self.ops[index].take().expect("checked above");
            self.live -= 1;
            // The caller may have gone. Then the buffer returns to its arena.
            let _ = request.reply.send(outcome.map(|()| request.slot));
        }
        Ok(())
    }

    fn next(&mut self) -> Option<cqueue::Entry> {
        self.io.completion().next()
    }
}

impl Drop for Ring {
    fn drop(&mut self) {
        while self.live > 0 {
            if self.wait().is_err() {
                // The kernel may still write to these buffers.
                std::process::abort();
            }
        }
    }
}

struct Request {
    source: usize,
    slot: Slot,
    offset: u64,
    len: usize,
    reply: oneshot::Sender<io::Result<Slot>>,
    _pin: Pin,
}

struct Shared {
    // `None` once the thread has stopped, for whatever reason.
    queue: Mutex<Option<Vec<Request>>>,
    sleeping: AtomicBool,
    closed: AtomicBool,
    event: OwnedFd,
}

impl Shared {
    fn wake(&self) {
        // Pairs with the driver, which sets the flag before its last look at
        // the queue. Either it sees the request or this sees the flag.
        if self.sleeping.swap(false, Ordering::SeqCst) {
            let one = 1u64.to_ne_bytes();
            // SAFETY: writes eight bytes from a live array to an open eventfd.
            unsafe { libc::write(self.event.as_raw_fd(), one.as_ptr().cast(), 8) };
        }
    }
}

/// A ring on its own thread, callable from any async task.
pub struct Driver {
    shared: Arc<Shared>,
    arenas: Vec<Arc<Arena>>,
    thread: Option<JoinHandle<()>>,
}

impl Driver {
    /// Fails where the kernel forbids or lacks io_uring. Callers can then use
    /// the blocking pool. `register` asks for registered buffers, and is only
    /// a wish: a limit on locked memory can rule them out.
    pub fn start(files: [File; 2], arenas: Vec<Arc<Arena>>, register: bool) -> io::Result<Self> {
        // SAFETY: takes no pointers. The result is checked before use.
        let event = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) };
        if event < 0 {
            return Err(io::Error::last_os_error());
        }
        let shared = Arc::new(Shared {
            queue: Mutex::new(Some(Vec::new())),
            sleeping: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            // SAFETY: a new descriptor that nothing else owns.
            event: unsafe { OwnedFd::from_raw_fd(event) },
        });
        let (ready, started) = std::sync::mpsc::channel();
        let theirs = Arc::clone(&shared);
        let buffers = arenas.clone();
        // The ring belongs to the thread that creates it.
        let thread = thread::Builder::new().name("uring".into()).spawn(move || {
            let ring = theirs.event.try_clone().and_then(|event| {
                let mut ring = Ring::new(files, buffers, register)?;
                ring.wake_on(event);
                Ok(ring)
            });
            match ring {
                Ok(ring) => {
                    let _ = ready.send(Ok(()));
                    drive(ring, &theirs);
                }
                Err(e) => drop(ready.send(Err(e))),
            }
        })?;
        started.recv().map_err(io::Error::other)??;
        Ok(Self {
            shared,
            arenas,
            thread: Some(thread),
        })
    }

    /// Fill the start of a slot from one of this driver's arenas. Dropping the
    /// future abandons the result. The ring keeps the slot and the pin until
    /// the kernel is done.
    pub async fn read(
        &self,
        source: usize,
        slot: Slot,
        offset: u64,
        len: usize,
        pin: Pin,
    ) -> io::Result<Slot> {
        if source > CACHED
            || !offset.is_multiple_of(PAGE as u64)
            || len > slot.size()
            || !self.arenas.iter().any(|arena| slot.belongs_to(arena))
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        let (reply, result) = oneshot::channel();
        {
            let mut queue = self.shared.queue.lock().unwrap();
            let queue = queue.as_mut().ok_or(ErrorKind::BrokenPipe)?;
            queue.push(Request {
                source,
                slot,
                offset,
                len,
                reply,
                _pin: pin,
            });
        }
        self.shared.wake();
        result.await.map_err(io::Error::other)?
    }
}

/// Refuse and drop requests that a stopped thread would never answer.
struct Stopped<'a>(&'a Shared);

impl Drop for Stopped<'_> {
    fn drop(&mut self) {
        // Pins may run arbitrary destructors, so drop them outside the lock.
        let queue = self.0.queue.lock().unwrap().take();
        drop(queue);
    }
}

fn drive(mut ring: Ring, shared: &Shared) {
    let _stopped = Stopped(shared);
    let mut batch = Vec::new();
    loop {
        if let Some(queue) = shared.queue.lock().unwrap().as_mut() {
            std::mem::swap(&mut batch, queue);
        }
        for request in batch.drain(..) {
            ring.read(request);
        }
        shared.sleeping.store(true, Ordering::SeqCst);
        let idle = shared
            .queue
            .lock()
            .unwrap()
            .as_ref()
            .is_none_or(Vec::is_empty);
        if !idle {
            shared.sleeping.store(false, Ordering::SeqCst);
            continue;
        }
        if shared.closed.load(Ordering::SeqCst) && ring.live == 0 {
            return;
        }
        ring.wait().expect("io_uring_enter");
        shared.sleeping.store(false, Ordering::SeqCst);
    }
}

impl Drop for Driver {
    fn drop(&mut self) {
        self.shared.closed.store(true, Ordering::SeqCst);
        self.shared.sleeping.store(true, Ordering::SeqCst);
        self.shared.wake();
        // The last pin of an abandoned read can own this driver. Then this runs
        // on the ring thread, which stops by itself.
        if let Some(thread) = self.thread.take()
            && thread.thread().id() != thread::current().id()
        {
            let _ = thread.join();
        }
    }
}
