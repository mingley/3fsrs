//! In-memory ownership of extent slots. The allocator lock protects only
//! bitmap/index changes. Readers retain an owning handle through their I/O.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::ops::Range;
use std::sync::{Arc, Mutex, MutexGuard};

use threefs_core::{Result, StatusCode, ThreeFsError};

use crate::CHUNKS_PER_GROUP;

/// Physical address within a single extent file. Addresses may be reused.
/// Only a live lease pins the associated bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Position {
    pub group: u32,
    pub slot: u8,
}

impl Position {
    fn bit(self) -> (usize, u64) {
        (usize::from(self.slot / 64), 1 << (self.slot % 64))
    }
}

type Bitmap = [u64; CHUNKS_PER_GROUP / 64];
const EMPTY: Bitmap = [0; 4];
const FULL: Bitmap = [u64::MAX; 4];

#[derive(Debug)]
struct State {
    // Nonempty groups, including positions held only by old readers.
    active_groups: BTreeMap<u32, Bitmap>,
    // Index of nonempty groups with at least one hole, ordered for packing.
    partial: BTreeSet<u32>,
    // Reusable empty groups below the allocation frontier.
    allocated_groups: BTreeSet<u32>,
    // Recovery can reserve isolated positions ahead of this cursor. Skip
    // those groups when reached, without enumerating unused disk capacity.
    unallocated_groups: Range<u32>,
    used: usize,
}

impl State {
    fn contains(&self, position: Position) -> bool {
        let (word, bit) = position.bit();
        self.active_groups
            .get(&position.group)
            .is_some_and(|map| map[word] & bit != 0)
    }

    fn first_hole(&self) -> Option<Position> {
        let &group = self.partial.first()?;
        let map = &self.active_groups[&group];
        let word = map.iter().position(|&bits| bits != u64::MAX)?;
        let slot = word * 64 + map[word].trailing_ones() as usize;
        Some(Position {
            group,
            slot: slot as u8,
        })
    }

    fn vacant_group(&mut self) -> Option<u32> {
        if let Some(&group) = self.allocated_groups.first() {
            return Some(group);
        }
        self.unallocated_groups
            .find(|group| !self.active_groups.contains_key(group))
    }
}

#[derive(Debug, Clone)]
pub(crate) struct Allocator(Arc<Mutex<State>>);

impl Allocator {
    pub(crate) fn new(groups: u32) -> Self {
        Self(Arc::new(Mutex::new(State {
            active_groups: BTreeMap::new(),
            partial: BTreeSet::new(),
            allocated_groups: BTreeSet::new(),
            unallocated_groups: 0..groups,
            used: 0,
        })))
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().expect("extent allocator poisoned")
    }

    pub(crate) fn used(&self) -> usize {
        self.state().used
    }

    pub(crate) fn active_groups(&self) -> usize {
        self.state().active_groups.len()
    }

    /// Includes slots pinned by readers. Exclude concurrent allocations if
    /// using this snapshot to truncate unused space at the end of the file.
    pub(crate) fn highest_group(&self) -> Option<u32> {
        self.state()
            .active_groups
            .last_key_value()
            .map(|(&group, _)| group)
    }

    /// Fill the lowest partially occupied group before opening an empty one.
    pub(crate) fn allocate(&self) -> Result<Lease> {
        let mut state = self.state();
        let position = match state.first_hole() {
            Some(hole) => hole,
            None => Position {
                group: state.vacant_group().ok_or_else(|| {
                    ThreeFsError::new(StatusCode::Unavailable, "no free extent slots")
                })?,
                slot: 0,
            },
        };
        Ok(self.claim(&mut state, position))
    }

    /// Rebuild a durable allocation. Reject aliasing even during recovery.
    pub(crate) fn reserve(&self, position: Position) -> Result<Lease> {
        let mut state = self.state();
        if position.group >= state.unallocated_groups.end || state.contains(position) {
            return Err(ThreeFsError::new(
                StatusCode::InvalidArgument,
                format!("invalid or duplicate extent {position:?}"),
            ));
        }
        Ok(self.claim(&mut state, position))
    }

    /// Pin a destination while leaving the source pinned by its current owner.
    /// Strictly decreasing group IDs prevent cycles and never open empty groups.
    pub(crate) fn relocate(&self, from: Position) -> Option<Lease> {
        let mut state = self.state();
        let to = state.first_hole()?;
        if to.group >= from.group || !state.contains(from) {
            return None;
        }
        Some(self.claim(&mut state, to))
    }

    fn claim(&self, state: &mut State, position: Position) -> Lease {
        let group = position.group;
        let map = state.active_groups.entry(group).or_default();
        if *map == EMPTY {
            state.allocated_groups.remove(&group);
            state.partial.insert(group);
        }
        let (word, bit) = position.bit();
        debug_assert_eq!(map[word] & bit, 0);
        map[word] |= bit;
        if *map == FULL {
            state.partial.remove(&group);
        }
        state.used += 1;
        Lease {
            allocator: self.clone(),
            position,
        }
    }
}

/// Single owner of a slot. Sharing happens at the chunk handle, so dropping
/// the last reader is sufficient to make a retired slot reusable.
pub(crate) struct Lease {
    allocator: Allocator,
    position: Position,
}

impl Lease {
    pub(crate) fn position(&self) -> Position {
        self.position
    }
}

impl fmt::Debug for Lease {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Lease").field(&self.position).finish()
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        let mut state = self.allocator.state();
        let group = self.position.group;
        let (word, bit) = self.position.bit();
        let map = state.active_groups.get_mut(&group).expect("leased group");
        debug_assert_ne!(map[word] & bit, 0);
        let was_full = *map == FULL;
        map[word] &= !bit;
        if *map == EMPTY {
            state.active_groups.remove(&group);
            state.partial.remove(&group);
            if group < state.unallocated_groups.start {
                state.allocated_groups.insert(group);
            }
        } else if was_full {
            state.partial.insert(group);
        }
        state.used -= 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fill_and_reuse_across_word_and_group_boundaries() {
        let allocator = Allocator::new(2);
        let mut slots = Vec::new();
        for group in 0..2 {
            for slot in 0..=u8::MAX {
                let lease = allocator.allocate().unwrap();
                assert_eq!(lease.position(), Position { group, slot });
                slots.push(Some(lease));
            }
        }
        assert_eq!(
            allocator.allocate().unwrap_err().code(),
            StatusCode::Unavailable
        );
        assert_eq!(allocator.active_groups(), 2);
        for index in [256, 255, 192, 191, 128, 127, 64, 63, 0] {
            slots[index] = None;
        }
        for index in [0, 63, 64, 127, 128, 191, 192, 255, 256] {
            let lease = allocator.allocate().unwrap();
            assert_eq!(lease.position().group, (index / 256) as u32);
            assert_eq!(lease.position().slot, index as u8);
            slots[index] = Some(lease);
        }
        assert_eq!(allocator.used(), 512);
        drop(slots);
        assert_eq!(allocator.active_groups(), 0);
        assert_eq!(
            allocator.allocate().unwrap().position(),
            Position { group: 0, slot: 0 }
        );
    }

    #[test]
    fn sparse_recovery_rejects_aliasing_and_skips_reserved_groups() {
        let allocator = Allocator::new(u32::MAX);
        let high = Position {
            group: u32::MAX - 1,
            slot: 255,
        };
        let pin = allocator.reserve(high).unwrap();
        assert!(allocator.reserve(high).is_err());
        assert!(
            allocator
                .reserve(Position {
                    group: u32::MAX,
                    slot: 0
                })
                .is_err()
        );
        assert_eq!(allocator.used(), 1);
        drop(pin);
        let mut pins = Vec::new();
        for slot in 0..=u8::MAX {
            pins.push(allocator.reserve(Position { group: 0, slot }).unwrap());
        }
        assert_eq!(allocator.allocate().unwrap().position().group, 1);
        drop(pins);
        assert_eq!(allocator.used(), 0);
    }

    #[test]
    fn reclaim_trailing_group_after_overwriting_a_full_group() {
        let allocator = Allocator::new(2);
        let mut slots: Vec<_> = (0..CHUNKS_PER_GROUP)
            .map(|_| allocator.allocate().unwrap())
            .collect();
        let old = slots[127].position();
        slots[127] = allocator.allocate().unwrap();
        assert_eq!(allocator.highest_group(), Some(1));
        let compacted = allocator.relocate(slots[127].position()).unwrap();
        assert_eq!(compacted.position(), old);
        slots[127] = compacted;
        assert_eq!(allocator.highest_group(), Some(0));
        drop(slots);
        assert_eq!(allocator.highest_group(), None);
    }

    #[test]
    fn relocation_keeps_reader_pinned_and_never_opens_a_group() {
        let allocator = Allocator::new(4);
        let from = Position { group: 3, slot: 7 };
        let source = Arc::new(allocator.reserve(from).unwrap());
        assert!(allocator.relocate(from).is_none());
        let _earlier = allocator.reserve(Position { group: 1, slot: 0 }).unwrap();
        let reader = source.clone();
        let target = allocator.relocate(from).unwrap();
        assert_eq!(target.position(), Position { group: 1, slot: 1 });
        assert!(allocator.relocate(target.position()).is_none());
        drop(source);
        assert!(allocator.reserve(from).is_err());
        drop(reader);
        assert_eq!(allocator.active_groups(), 1);
        assert!(allocator.relocate(from).is_none());
        assert!(allocator.reserve(from).is_ok());
    }

    #[test]
    fn concurrent_allocations_are_unique_across_clones() {
        let allocator = Allocator::new(2);
        let mut handles = Vec::new();
        for _ in 0..8 {
            let other = allocator.clone();
            handles.push(std::thread::spawn(move || {
                (0..64)
                    .map(|_| other.allocate().unwrap())
                    .collect::<Vec<_>>()
            }));
        }
        let leases: Vec<_> = handles
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .collect();
        let unique: BTreeSet<_> = leases.iter().map(Lease::position).collect();
        assert_eq!(unique.len(), 512);
        drop(leases);
        assert_eq!(allocator.used(), 0);
    }
}
