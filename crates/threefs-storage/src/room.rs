//! Whether a chain has room for another write.
//!
//! A write that a later member has no space for would stay staged at the head
//! until there is some, with an unknown outcome for its client. So the members
//! tell the head how many slots they have left, when it starts to lead and
//! then regularly. The head counts what it admits in between, and refuses a
//! write while it still has no effect.
//!
//! The count is an estimate. Whatever it misses is staged and stays pending
//! as described, so it only has to be right most of the time.

use std::sync::Mutex;
use std::time::Duration;

use threefs_core::{Result, StatusCode, ThreeFsError};
use threefs_proto::services::{ChainSpace, Room};

/// How often a head asks.
pub(crate) const INTERVAL: Duration = Duration::from_secs(1);
/// The metadata log lives on the same file system. If it cannot grow, the
/// disk is lost, so no chunk may take the last of the space.
const LOG_BYTES: u64 = 64 << 20;

/// What a replica reports, given its space and the bytes that are left on its
/// file system. `log` is the length of its metadata log, of which it may have
/// to write a second copy.
pub(crate) fn measure(space: &ChainSpace, left: u64, log: u64) -> Room {
    let reserve = (space.slots / 64).clamp(8, 1024);
    let free = if left < LOG_BYTES.saturating_add(log) {
        0
    } else {
        space.slots.saturating_sub(space.used)
    };
    Room { free, reserve }
}

/// What a write does to the slots of each member.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Need {
    /// Takes one for good.
    New,
    /// Takes one and then returns that of the version before.
    Same,
    /// Like [`Need::Same`], and nobody can make room without it.
    Removal,
}

#[derive(Default)]
struct State {
    /// Of the fullest member. Without it nothing is refused.
    known: Option<Room>,
    /// Slots that the members may not have counted.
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
    need: Need,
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

    pub fn learn(&self, mark: Mark, rooms: impl Iterator<Item = Room>) {
        let least = rooms.min_by_key(|room| room.free.saturating_sub(room.reserve));
        let mut state = self.0.lock().unwrap();
        state.known = least;
        // Less if a write that ran at the mark has returned its slot since.
        state.taken = state.taken.saturating_sub(mark.taken).max(state.running);
    }

    pub fn is_full(&self) -> bool {
        let state = self.0.lock().unwrap();
        !state.allows(Need::New)
    }

    pub fn admit(&self, need: Need) -> Result<Permit<'_>> {
        let mut state = self.0.lock().unwrap();
        if !state.allows(need) {
            return Err(ThreeFsError::new(
                StatusCode::NoSpace,
                "a replica of this chain is full",
            ));
        }
        state.taken += 1;
        state.running += 1;
        Ok(Permit {
            budget: self,
            need,
            done: false,
        })
    }
}

impl State {
    fn allows(&self, need: Need) -> bool {
        let Some(room) = &self.known else {
            return true;
        };
        let left = room.free.saturating_sub(self.taken);
        match need {
            Need::New => left > room.reserve,
            Need::Same => left > room.reserve / 2,
            Need::Removal => true,
        }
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
        state.running -= 1;
        // A failed one may still hold its slot somewhere.
        if self.done && self.need != Need::New {
            state.taken -= 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn room(free: u64) -> Room {
        Room { free, reserve: 8 }
    }

    #[test]
    fn only_removals_may_use_the_whole_reserve() {
        let budget = Budget::default();
        assert!(budget.admit(Need::New).is_ok(), "nothing is known yet");
        budget.learn(budget.mark(), [room(100), room(10)].into_iter());
        budget.admit(Need::New).unwrap().complete();
        // An overwrite gives back what it took.
        for _ in 0..20 {
            budget.admit(Need::Same).unwrap().complete();
        }
        budget.admit(Need::New).unwrap().complete();
        let refused = budget.admit(Need::New).err().unwrap();
        assert_eq!(refused.code(), StatusCode::NoSpace);
        assert!(budget.is_full());
        let running: Vec<_> = (0..4).map(|_| budget.admit(Need::Same)).collect();
        assert!(running.iter().all(Result::is_ok));
        assert!(budget.admit(Need::Same).is_err());
        assert!((0..20).all(|_| budget.admit(Need::Removal).is_ok()));
    }

    #[test]
    fn writes_during_a_measurement_are_not_forgotten() {
        let budget = Budget::default();
        budget.admit(Need::New).unwrap().complete();
        let running = budget.admit(Need::Same).unwrap();
        let mark = budget.mark();
        budget.admit(Need::New).unwrap().complete();
        budget.learn(mark, [room(11)].into_iter());
        // One runs and one ended since. The first one was counted.
        assert!(budget.admit(Need::New).is_ok());
        assert!(budget.admit(Need::New).is_err());
        running.complete();
        budget.learn(budget.mark(), [room(11)].into_iter());
        assert!((0..3).all(|_| budget.admit(Need::New).is_ok()));
        assert!(budget.admit(Need::New).is_err());
        // Without members to ask, nothing is refused.
        budget.learn(budget.mark(), std::iter::empty());
        assert!(!budget.is_full());
    }

    #[test]
    fn the_log_keeps_room_to_grow() {
        let space = ChainSpace {
            slot_bytes: 4096,
            slots: 2048,
            used: 48,
        };
        assert_eq!(measure(&space, u64::MAX, 9).free, 2000);
        assert_eq!(measure(&space, LOG_BYTES + 8, 9).free, 0);
        assert_eq!(measure(&space, u64::MAX, 9).reserve, 32);
    }
}
