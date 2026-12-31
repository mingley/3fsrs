//! Whether a chain has room for another write.
//!
//! A write that a later member has no space for would stay staged at the head
//! until there is some, with an unknown outcome for its client. So the members
//! tell the head how many bytes they have left, when it starts to lead and
//! then regularly. The head counts what it admits in between, and refuses a
//! write while it still has no effect.
//!
//! Free bytes are not alike. A hole left by a small chunk is no use to a large
//! one, unless there are enough of them to empty a region. So a member reports
//! one number for each size of slots. The engine's own reserve, which
//! keeps a full target able to delete, is in none of them.
//!
//! The count is an estimate. Whatever it misses is staged and stays pending
//! as described, so it only has to be right most of the time. The reserve here
//! covers what is missing: chunks that cannot move because someone reads or
//! writes them, images sent ahead, and slots larger than needed.

use std::sync::Mutex;
use std::time::Duration;

use threefs_chunk::EngineConfig;
use threefs_core::{Result, StatusCode, ThreeFsError};
use threefs_proto::services::Room;

use crate::target::DEFAULT_LAYOUT;

/// How often a head asks.
pub(crate) const INTERVAL: Duration = Duration::from_secs(1);
/// Left for the metadata log and everything else on the file system.
pub(crate) const LOG_BYTES: u64 = 64 << 20;
/// Enough for the writes in flight on any disk.
const MAX_RESERVE: u64 = 1 << 30;

/// Which entry of [`Room::free`] applies to a chunk.
fn class(len: usize) -> usize {
    DEFAULT_LAYOUT.class_of(len as u32).into()
}

/// What a chunk takes up at any member. Their slots have the same sizes, except
/// that the largest one can be cut short.
fn slot(len: usize) -> u64 {
    DEFAULT_LAYOUT.slot_size(class(len) as u8).into()
}

/// What a replica reports, given the bytes that its file system has for it and
/// those that its engine has for chunks of each class.
pub(crate) fn measure(layout: EngineConfig, free: u64, engine: Vec<u64>) -> Room {
    let capacity = u64::from(layout.regions - 1) * layout.region_size();
    // A region holds sixteen of the largest chunks, so this leaves most of even
    // the smallest target.
    let least = 4 * u64::from(layout.max_chunk);
    Room {
        free: engine.into_iter().map(|room| room.min(free)).collect(),
        reserve: (capacity / 64).clamp(least, MAX_RESERVE),
    }
}

/// Bytes left for chunks of this class. The last number is also for those that
/// this member's largest slot is too short for on paper.
fn at(room: &Room, class: usize) -> u64 {
    let free = room.free.get(class).or(room.free.last());
    free.copied().unwrap_or_default()
}

#[derive(Default)]
struct State {
    /// Of all members. Without any, nothing is refused.
    known: Vec<Room>,
    /// Bytes that the members may not have counted.
    taken: u64,
    running: u64,
}

#[derive(Default)]
pub(crate) struct Budget(Mutex<State>);

/// Taken before asking the members.
pub(crate) struct Mark {
    taken: u64,
}

/// One admitted write.
pub(crate) struct Permit<'a> {
    budget: &'a Budget,
    takes: u64,
    /// What it frees in the end, as far as that was not more than it took.
    returns: u64,
    done: bool,
}

impl Budget {
    pub fn mark(&self) -> Mark {
        let state = self.0.lock().unwrap();
        // The writes in progress may or may not be part of the answers.
        Mark {
            taken: state.taken - state.running,
        }
    }

    pub fn learn(&self, mark: Mark, rooms: Vec<Room>) {
        let mut state = self.0.lock().unwrap();
        state.known = rooms;
        // Less if a write that ran at the mark has returned its space since.
        state.taken = state.taken.saturating_sub(mark.taken).max(state.running);
    }

    /// Whether some new chunks are refused. The largest are the first.
    pub fn is_full(&self) -> bool {
        let state = self.0.lock().unwrap();
        state.known.iter().any(|room| {
            let last = room.free.len().saturating_sub(1).min(u8::MAX.into());
            let largest = DEFAULT_LAYOUT.slot_size(last as u8);
            at(room, last) < state.taken + room.reserve + u64::from(largest)
        })
    }

    /// `size` and `replaced` are those of the new image and the one it replaces,
    /// or 0 if there is none.
    pub fn admit(&self, size: usize, replaced: usize, removal: bool) -> Result<Permit<'_>> {
        let takes = slot(size);
        let frees = if replaced > 0 { slot(replaced) } else { 0 };
        let mut state = self.0.lock().unwrap();
        let fits = |room: &Room| {
            let left = at(room, class(size)).saturating_sub(state.taken);
            match (removal, takes <= frees) {
                // The members have a reserve for these.
                (true, true) => true,
                // Many receipts can make the tombstone of a small value larger
                // than that. Enough of those would use up that reserve.
                (true, false) if replaced > 0 => left >= takes,
                (false, true) => left >= takes + room.reserve / 2,
                _ => left >= takes + room.reserve,
            }
        };
        if !state.known.iter().all(fits) {
            return Err(ThreeFsError::new(
                StatusCode::NoSpace,
                "a replica of this chain is full",
            ));
        }
        state.taken += takes;
        state.running += takes;
        Ok(Permit {
            budget: self,
            takes,
            returns: takes.min(frees),
            done: false,
        })
    }
}

impl Permit<'_> {
    /// Every member has completed the write.
    pub fn complete(mut self) {
        self.done = true;
    }
}

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        let mut state = self.budget.0.lock().unwrap();
        state.running -= self.takes;
        // A failed one may still hold its slot somewhere.
        if self.done {
            state.taken -= self.returns;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const KIB: usize = 1 << 10;

    /// Free pages for small chunks and for large ones.
    fn room(small: u64, large: u64) -> Room {
        let page = 4096;
        Room {
            free: vec![small * page, large * page],
            reserve: 8 * page,
        }
    }

    fn admit(budget: &Budget, size: usize, replaced: usize) -> bool {
        let permit = budget.admit(size, replaced, false);
        permit.map(Permit::complete).is_ok()
    }

    #[test]
    fn only_removals_may_use_the_whole_reserve() {
        let budget = Budget::default();
        assert!(admit(&budget, 100, 0), "nothing is known yet");
        budget.learn(budget.mark(), vec![room(100, 100), room(10, 10)]);
        assert!(admit(&budget, 100, 0));
        // An overwrite gives back what it took.
        assert!((0..20).all(|_| admit(&budget, 4096, 1)));
        assert!(admit(&budget, 100, 0));
        let refused = budget.admit(100, 0, false).err().unwrap();
        assert_eq!(refused.code(), StatusCode::NoSpace);
        assert!(!admit(&budget, 4097, 4096), "it would need another slot");
        assert!(budget.is_full());
        let running: Vec<_> = (0..4).map(|_| budget.admit(9, 9, false)).collect();
        assert!(running.iter().all(Result::is_ok));
        assert!(budget.admit(9, 9, false).is_err());
        assert!((0..4).all(|_| budget.admit(9, 9, true).is_ok()));
        // Nothing is left now, except for removals that free enough.
        assert!(budget.admit(5000, 9, true).is_err());
        assert!(budget.admit(9, 0, true).is_err());
        assert!((0..20).all(|_| budget.admit(9, 9, true).is_ok()));
    }

    #[test]
    fn small_holes_are_for_small_chunks_only() {
        let budget = Budget::default();
        budget.learn(budget.mark(), vec![room(1000, 11), room(1000, 1000)]);
        assert!(admit(&budget, 8 * KIB, 0));
        assert!(!admit(&budget, 8 * KIB, 0));
        // The last number is for all that are larger.
        assert!(!admit(&budget, 64 * KIB, 0));
        assert!(admit(&budget, 4 * KIB, 0));
        // A member that says nothing has nothing.
        let nothing = Room {
            free: Vec::new(),
            reserve: 0,
        };
        budget.learn(budget.mark(), vec![nothing]);
        assert!(!admit(&budget, 1, 0));
    }

    #[test]
    fn writes_during_a_measurement_are_not_forgotten() {
        let budget = Budget::default();
        assert!(admit(&budget, 1, 0));
        let running = budget.admit(1, 1, false).unwrap();
        let mark = budget.mark();
        assert!(admit(&budget, 1, 0));
        budget.learn(mark, vec![room(11, 11)]);
        // One runs and one ended since. The first one was counted.
        assert!(admit(&budget, 1, 0));
        assert!(!admit(&budget, 1, 0));
        running.complete();
        budget.learn(budget.mark(), vec![room(11, 11)]);
        assert!((0..3).all(|_| admit(&budget, 1, 0)));
        assert!(!admit(&budget, 1, 0));
        // Without members to ask, nothing is refused.
        budget.learn(budget.mark(), Vec::new());
        assert!(!budget.is_full());
    }

    #[test]
    fn the_reserve_suits_small_and_large_targets() {
        let mib = 1 << 20;
        let reserve = |max_kib: u32, capacity: u64| {
            let layout = EngineConfig::with_capacity(max_kib << 10, capacity).unwrap();
            let room = measure(layout, 100, vec![200, 50]);
            assert_eq!(room.free, [100, 50]);
            room.reserve
        };
        assert_eq!(reserve(4, 2 * mib), 16 << 10);
        assert_eq!(reserve(68, 16 * mib), 4 * (68 << 10));
        assert_eq!(reserve(1024, 32 * mib), 4 * mib);
        assert_eq!(reserve(1024, 16 << 30), 256 * mib - (mib >> 2));
        assert_eq!(reserve(1024, 1 << 40), 1 << 30);
    }

    #[test]
    fn no_member_uses_a_larger_slot_than_the_head_counts() {
        for max in [4, 20, 68, 516, 1000, 1024].map(|n| n * KIB) {
            let layout = EngineConfig {
                max_chunk: max as u32,
                regions: 2,
            };
            for len in (1..=max).step_by(1000).chain([max]) {
                let own = layout.class_of(len as u32);
                assert_eq!(usize::from(own), class(len));
                assert!(u64::from(layout.slot_size(own)) <= slot(len));
            }
        }
    }
}
