//! Page-aligned buffers with one owner each, shared by every direct reader.

use std::alloc::{Layout, alloc_zeroed, dealloc, handle_alloc_error};
use std::ptr::NonNull;
use std::sync::{Arc, Mutex};

use tokio::sync::Semaphore;

pub const PAGE: usize = 4096;

pub struct Arena {
    base: NonNull<u8>,
    layout: Layout,
    slot_size: usize,
    free: Mutex<Vec<u16>>,
    available: Semaphore,
}

// SAFETY: the memory is reachable only through `Slot`s. The free list hands out
// each index once, so no two threads can touch the same bytes.
unsafe impl Send for Arena {}
// SAFETY: as above. The other fields are themselves `Sync`.
unsafe impl Sync for Arena {}

impl Arena {
    pub fn new(slots: u16, slot_size: usize) -> Arc<Self> {
        assert!(slots > 0 && slot_size > 0 && slot_size.is_multiple_of(PAGE));
        let layout = Layout::from_size_align(usize::from(slots) * slot_size, PAGE).unwrap();
        // SAFETY: the layout has a non-zero size.
        let base = NonNull::new(unsafe { alloc_zeroed(layout) })
            .unwrap_or_else(|| handle_alloc_error(layout));
        Arc::new(Self {
            base,
            layout,
            slot_size,
            free: Mutex::new((0..slots).rev().collect()),
            available: Semaphore::new(slots.into()),
        })
    }

    pub fn slot_size(&self) -> usize {
        self.slot_size
    }

    /// The address of every slot, in index order, to register with a ring.
    pub fn iovecs(&self) -> Vec<libc::iovec> {
        (0..self.layout.size() / self.slot_size)
            .map(|i| libc::iovec {
                iov_base: self.base.as_ptr().wrapping_add(i * self.slot_size).cast(),
                iov_len: self.slot_size,
            })
            .collect()
    }

    pub async fn acquire(self: &Arc<Self>) -> Slot {
        self.available.acquire().await.unwrap().forget();
        self.take()
    }

    pub fn try_acquire(self: &Arc<Self>) -> Option<Slot> {
        self.available.try_acquire().ok()?.forget();
        Some(self.take())
    }

    fn take(self: &Arc<Self>) -> Slot {
        let index = self.free.lock().unwrap().pop().expect("a permit per slot");
        Slot {
            arena: Arc::clone(self),
            index,
        }
    }

    #[cfg(test)]
    pub fn available(&self) -> usize {
        self.available.available_permits()
    }
}

impl Drop for Arena {
    fn drop(&mut self) {
        // SAFETY: allocated in `new` with this layout. Every slot holds an
        // `Arc`, and a ring keeps the slots of its reads, so none is in use.
        unsafe { dealloc(self.base.as_ptr(), self.layout) }
    }
}

/// Exclusive use of one buffer until dropped.
pub struct Slot {
    arena: Arc<Arena>,
    index: u16,
}

impl Slot {
    pub fn index(&self) -> u16 {
        self.index
    }

    pub fn belongs_to(&self, arena: &Arc<Arena>) -> bool {
        Arc::ptr_eq(&self.arena, arena)
    }

    pub fn as_ptr(&self) -> *mut u8 {
        let offset = usize::from(self.index) * self.arena.slot_size;
        self.arena.base.as_ptr().wrapping_add(offset)
    }
}

impl std::ops::Deref for Slot {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        // SAFETY: in bounds and initialized by `alloc_zeroed`. This slot is the
        // only owner, and a ring owns the slot while the kernel may write to it.
        unsafe { std::slice::from_raw_parts(self.as_ptr(), self.arena.slot_size) }
    }
}

impl std::ops::DerefMut for Slot {
    fn deref_mut(&mut self) -> &mut [u8] {
        // SAFETY: as for `deref`, and `&mut self` excludes other borrows.
        unsafe { std::slice::from_raw_parts_mut(self.as_ptr(), self.arena.slot_size) }
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        self.arena.free.lock().unwrap().push(self.index);
        self.arena.available.add_permits(1);
    }
}
