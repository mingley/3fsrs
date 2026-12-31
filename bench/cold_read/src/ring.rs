//! Direct reads through io_uring into registered buffers.

use std::fs::File;
use std::io::{self, ErrorKind};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};

use io_uring::{IoUring, cqueue, opcode, squeue, types};
use tokio::sync::oneshot;

use crate::arena::{Arena, PAGE, Slot};

const WAKE: u64 = u64::MAX;

struct Op<T> {
    slot: Slot,
    offset: u64,
    len: usize,
    done: usize,
    tag: T,
}

/// A ring used by one thread. It owns the buffer of every read in flight.
pub struct Ring<T> {
    io: IoUring,
    ops: Vec<Option<Op<T>>>,
    live: usize,
    wake: Option<OwnedFd>,
    // Declared last: buffers and file outlive the ring that refers to them.
    _file: File,
    arena: Arc<Arena>,
}

impl<T> Ring<T> {
    /// `file` must be open for direct reads.
    pub fn new(file: File, arena: Arc<Arena>) -> io::Result<Self> {
        let iovecs = arena.iovecs();
        // One entry per buffer and one for the wakeup, so the queue never fills.
        let io = IoUring::builder()
            .setup_single_issuer()
            .setup_defer_taskrun()
            .build(iovecs.len() as u32 + 1)?;
        // SAFETY: the arena outlives the ring, which holds an `Arc` to it.
        unsafe { io.submitter().register_buffers(&iovecs)? };
        io.submitter().register_files(&[file.as_raw_fd()])?;
        Ok(Self {
            io,
            ops: iovecs.iter().map(|_| None).collect(),
            live: 0,
            wake: None,
            _file: file,
            arena,
        })
    }

    pub fn live(&self) -> usize {
        self.live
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

    /// Queue a read of `len` bytes. `wait` submits it.
    pub fn read(&mut self, slot: Slot, offset: u64, len: usize, tag: T) {
        assert!(offset.is_multiple_of(PAGE as u64) && len <= self.arena.slot_size());
        let index = usize::from(slot.index());
        assert!(self.ops[index].is_none());
        self.ops[index] = Some(Op {
            slot,
            offset,
            len,
            done: 0,
            tag,
        });
        self.live += 1;
        self.start(index);
    }

    fn start(&mut self, index: usize) {
        let op = self.ops[index].as_ref().unwrap();
        // Direct I/O needs whole blocks. The slot has room for the last one.
        let len = op.len.next_multiple_of(PAGE) - op.done;
        let entry = opcode::ReadFixed::new(
            types::Fixed(0),
            op.slot.as_ptr().wrapping_add(op.done),
            len as u32,
            op.slot.index(),
        )
        .offset(op.offset + op.done as u64)
        .build()
        .user_data(index as u64);
        // SAFETY: `ops` keeps the slot until the completion is reaped, and
        // `Drop` waits for every read. The range lies inside that slot.
        unsafe { self.push(&entry) }
    }

    /// Submit queued reads, wait for a completion or a wakeup, then pass each
    /// finished read to `finish`.
    pub fn wait(&mut self, mut finish: impl FnMut(T, io::Result<Slot>)) -> io::Result<()> {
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
                    if op.done >= op.len {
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
            let Op { slot, tag, .. } = self.ops[index].take().unwrap();
            self.live -= 1;
            finish(tag, outcome.map(|()| slot));
        }
        Ok(())
    }

    fn next(&mut self) -> Option<cqueue::Entry> {
        self.io.completion().next()
    }
}

impl<T> Drop for Ring<T> {
    fn drop(&mut self) {
        while self.live > 0 {
            if self.wait(|_, _| {}).is_err() {
                // The kernel may still write to these buffers.
                std::process::abort();
            }
        }
    }
}

type Reply = oneshot::Sender<io::Result<Slot>>;

struct Request {
    slot: Slot,
    offset: u64,
    len: usize,
    reply: Reply,
}

struct Shared {
    queue: Mutex<Vec<Request>>,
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
    arena: Arc<Arena>,
    thread: Option<JoinHandle<()>>,
}

impl Driver {
    /// Fails where the kernel forbids or lacks io_uring. Callers can then use
    /// the blocking pool.
    pub fn start(file: File, arena: Arc<Arena>) -> io::Result<Self> {
        // SAFETY: takes no pointers. The result is checked before use.
        let event = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) };
        if event < 0 {
            return Err(io::Error::last_os_error());
        }
        let shared = Arc::new(Shared {
            queue: Mutex::default(),
            sleeping: AtomicBool::new(false),
            closed: AtomicBool::new(false),
            // SAFETY: a new descriptor that nothing else owns.
            event: unsafe { OwnedFd::from_raw_fd(event) },
        });
        let (ready, started) = std::sync::mpsc::channel();
        let theirs = Arc::clone(&shared);
        let buffers = Arc::clone(&arena);
        // The ring belongs to the thread that creates it.
        let thread = thread::Builder::new().name("uring".into()).spawn(move || {
            let ring = theirs.event.try_clone().and_then(|event| {
                let mut ring = Ring::new(file, buffers)?;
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
            arena,
            thread: Some(thread),
        })
    }

    pub async fn buffer(&self) -> Slot {
        self.arena.acquire().await
    }

    /// Fill a buffer from this driver's arena. Dropping the future abandons the
    /// result. The ring keeps the buffer until the kernel is done with it.
    pub async fn read(&self, slot: Slot, offset: u64, len: usize) -> io::Result<Slot> {
        if !offset.is_multiple_of(PAGE as u64)
            || len > self.arena.slot_size()
            || !slot.belongs_to(&self.arena)
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        let (reply, result) = oneshot::channel();
        self.shared.queue.lock().unwrap().push(Request {
            slot,
            offset,
            len,
            reply,
        });
        self.shared.wake();
        result.await.map_err(io::Error::other)?
    }
}

fn drive(mut ring: Ring<Reply>, shared: &Shared) {
    let mut batch = Vec::new();
    loop {
        std::mem::swap(&mut batch, &mut shared.queue.lock().unwrap());
        for request in batch.drain(..) {
            ring.read(request.slot, request.offset, request.len, request.reply);
        }
        shared.sleeping.store(true, Ordering::SeqCst);
        if !shared.queue.lock().unwrap().is_empty() {
            shared.sleeping.store(false, Ordering::SeqCst);
            continue;
        }
        if shared.closed.load(Ordering::SeqCst) && ring.live() == 0 {
            return;
        }
        ring.wait(|reply, result| drop(reply.send(result)))
            .expect("io_uring_enter");
        shared.sleeping.store(false, Ordering::SeqCst);
    }
}

impl Drop for Driver {
    fn drop(&mut self) {
        self.shared.closed.store(true, Ordering::SeqCst);
        self.shared.sleeping.store(true, Ordering::SeqCst);
        self.shared.wake();
        let _ = self.thread.take().unwrap().join();
    }
}
