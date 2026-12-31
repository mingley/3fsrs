//! In-memory ownership of extent slots. The allocator lock protects only
//! bitmap/index changes. Readers retain an owning handle through their I/O.
//!
//! A region belongs to a class from its first slot to its last. Chunks go to the
//! fullest region with a hole, so that others run empty. Only a chunk that finds
//! no such region opens a new one.
//!
//! The last free region is a reserve. Only `allocate_from_reserve` opens it, and
//! while no other region is free nothing else gets a slot in it, except small
//! chunks that leave another region empty. As soon as a
//! region becomes free, that one is the reserve and this one is like any other.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard};

use threefs_core::{Result, StatusCode, ThreeFsError};

use crate::EngineConfig;

/// Physical address within a single extent file. Addresses may be reused.
/// Only a live lease pins the associated bytes. The class gives the size of all
/// slots in the region. See [`EngineConfig::offset`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Position {
    pub region: u32,
    pub class: u8,
    pub slot: u16,
}

/// Images up to this size can use the reserve.
pub const RESERVE_LIMIT: u32 = 16 << 10;

/// How full a region is, in eighths. Changes rarely as slots come and go.
type Level = u32;
const LEVELS: u32 = 8;

#[derive(Debug)]
struct Region {
    class: u8,
    slots: u32,
    used: u32,
    /// Words before this one are full.
    first: usize,
    /// Being emptied. Its holes are not available.
    closed: bool,
    /// Bits after the last slot are set.
    bits: Box<[u64]>,
}

impl Region {
    fn new(class: u8, slots: u32) -> Self {
        let mut bits = vec![0; slots.div_ceil(64) as usize].into_boxed_slice();
        if !slots.is_multiple_of(64) {
            *bits.last_mut().expect("nonempty region") = u64::MAX << (slots % 64);
        }
        Self {
            class,
            slots,
            used: 0,
            first: 0,
            closed: false,
            bits,
        }
    }

    fn holds(&self, slot: u16) -> bool {
        let slot = usize::from(slot);
        (self.bits[slot / 64] >> (slot % 64)) & 1 != 0
    }

    fn take(&mut self, slot: u16) {
        debug_assert!(!self.holds(slot));
        let slot = usize::from(slot);
        self.bits[slot / 64] |= 1 << (slot % 64);
        self.used += 1;
    }

    fn release(&mut self, slot: u16) {
        debug_assert!(self.holds(slot));
        let slot = usize::from(slot);
        self.bits[slot / 64] &= !(1 << (slot % 64));
        self.used -= 1;
        self.first = self.first.min(slot / 64);
    }

    fn hole(&mut self) -> u16 {
        while self.bits[self.first] == u64::MAX {
            self.first += 1;
        }
        (self.first * 64) as u16 + self.bits[self.first].trailing_ones() as u16
    }

    fn holes(&self) -> u32 {
        self.slots - self.used
    }

    fn level(&self) -> Level {
        self.used * LEVELS / self.slots
    }
}

/// Regions of one class with holes that anyone may use.
#[derive(Debug, Default)]
struct Class {
    /// Ordered from empty to full, and from the end of the file to its start.
    partial: BTreeSet<(Level, Reverse<u32>)>,
    holes: u64,
}

#[derive(Debug)]
struct State {
    config: EngineConfig,
    // Nonempty regions, including slots held only by old readers.
    active: BTreeMap<u32, Region>,
    classes: Box<[Class]>,
    /// In use, although it is the last one.
    reserve: Option<u32>,
    // Empty regions before `frontier`. Those in `stale` may own disk blocks.
    clean: BTreeSet<u32>,
    stale: BTreeSet<u32>,
    /// Nothing from here on was ever used.
    frontier: u32,
    // Taken out of `stale` to give its blocks back.
    cleaning: u32,
    used: usize,
    used_bytes: u64,
    /// How many slots of a region hold chunks that a smaller class would fit.
    guests: BTreeMap<u32, u32>,
    /// The same, by the class where they belong.
    homeless: Box<[u64]>,
}

fn full() -> ThreeFsError {
    ThreeFsError::new(StatusCode::NoSpace, "no free extent slots")
}

/// A region whose chunks have room elsewhere.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Victim {
    pub region: u32,
}

/// Room in bytes, in units of slots and regions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Space {
    /// All regions but the reserve.
    pub capacity: u64,
    /// Free slots and free regions, without the reserve.
    pub free: u64,
    /// Slots in use.
    pub used: u64,
}

impl State {
    fn free_regions(&self) -> u32 {
        self.config.regions - self.active.len() as u32 - self.cleaning
    }

    fn fits(&self, region: u32, len: u32) -> bool {
        let region = &self.active[&region];
        region.holes() > 0 && len <= self.config.slot_size(region.class)
    }

    /// Change a region and keep the index of its class in step.
    fn change<T>(&mut self, id: u32, op: impl FnOnce(&mut Region) -> T) -> T {
        let reserved = self.reserve == Some(id);
        let listed = |region: &Region| {
            let open = !reserved && !region.closed && region.holes() > 0;
            open.then(|| (region.level(), region.holes()))
        };
        let region = self.active.get_mut(&id).expect("region in use");
        let before = listed(region);
        let result = op(region);
        let after = listed(region);
        let class = &mut self.classes[usize::from(region.class)];
        if before.map(|b| b.0) != after.map(|a| a.0) {
            if let Some((level, _)) = before {
                class.partial.remove(&(level, Reverse(id)));
            }
            if let Some((level, _)) = after {
                class.partial.insert((level, Reverse(id)));
            }
        }
        class.holes -= u64::from(before.map_or(0, |b| b.1));
        class.holes += u64::from(after.map_or(0, |a| a.1));
        result
    }

    /// The fullest region of a class that has a hole.
    fn partial(&self, class: u8) -> Option<u32> {
        let (_, Reverse(region)) = self.classes[usize::from(class)].partial.last()?;
        Some(*region)
    }

    /// Give a free region to a class. Prefer one that still has disk blocks.
    fn open(&mut self, class: u8) -> u32 {
        let id = self.stale.pop_first().or_else(|| self.clean.pop_first());
        let id = id.unwrap_or_else(|| {
            let id = self.frontier;
            self.frontier += 1;
            id
        });
        self.insert(id, class);
        id
    }

    fn insert(&mut self, id: u32, class: u8) {
        let region = Region::new(class, self.config.slots(class));
        let holes = u64::from(region.holes());
        self.active.insert(id, region);
        let class = &mut self.classes[usize::from(class)];
        class.partial.insert((0, Reverse(id)));
        class.holes += holes;
    }

    /// Hold back a region from everything but the reserve, or stop doing so.
    fn set_reserve(&mut self, region: Option<u32>) {
        for (id, reserve) in [(self.reserve, None), (region, region)] {
            if let Some(id) = id {
                // `change` compares with what is listed right now.
                self.change(id, |r| r.closed = true);
                self.reserve = reserve;
                self.change(id, |r| r.closed = false);
            }
        }
        self.reserve = region;
    }
}

#[derive(Debug, Clone)]
pub(crate) struct Allocator(Arc<Mutex<State>>);

impl Allocator {
    pub(crate) fn new(config: EngineConfig) -> Self {
        Self(Arc::new(Mutex::new(State {
            config,
            active: BTreeMap::new(),
            classes: (0..config.classes()).map(|_| Class::default()).collect(),
            reserve: None,
            clean: BTreeSet::new(),
            stale: BTreeSet::new(),
            frontier: 0,
            cleaning: 0,
            used: 0,
            used_bytes: 0,
            guests: BTreeMap::new(),
            homeless: vec![0; config.classes().into()].into(),
        })))
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().expect("extent allocator poisoned")
    }

    pub(crate) fn used(&self) -> usize {
        self.state().used
    }

    pub(crate) fn active_regions(&self) -> usize {
        self.state().active.len()
    }

    pub(crate) fn space(&self) -> Space {
        let state = self.state();
        let region = state.config.region_size();
        let sizes = (0..).map(|class| u64::from(state.config.slot_size(class)));
        let holes = state.classes.iter().zip(sizes);
        let free: u64 = holes.map(|(class, size)| class.holes * size).sum();
        Space {
            capacity: u64::from(state.config.regions - 1) * region,
            free: free + u64::from(state.free_regions().saturating_sub(1)) * region,
            used: state.used_bytes,
        }
    }

    /// For each class, the bytes that new chunks of this size could take if
    /// others moved first. Small chunks in larger slots hide some of it until
    /// they have moved to slots of their own.
    pub(crate) fn room(&self) -> Vec<u64> {
        let state = self.state();
        let config = state.config;
        let holes: Vec<_> = state.classes.iter().map(|class| class.holes).collect();
        let slots = |class: usize| u64::from(config.slots(class as u8));
        // Holes that add up to a region make one for any class.
        let whole = |class: usize| holes[class] / slots(class);
        let classes = 0..holes.len();
        let regions = u64::from(state.free_regions()) + classes.clone().map(whole).sum::<u64>();
        // Of the others, a chunk can take a larger one, but wastes what is left.
        let mut larger: u64 = classes.clone().map(|c| holes[c] % slots(c)).sum();
        let room = classes.map(|class| {
            let count = larger + regions.saturating_sub(1) * slots(class);
            larger -= holes[class] % slots(class);
            count * u64::from(config.slot_size(class as u8))
        });
        room.collect()
    }

    /// Regions with chunks that belong into smaller slots.
    pub(crate) fn with_guests(&self) -> Vec<u32> {
        self.state().guests.keys().copied().collect()
    }

    /// Whether some of these chunks can move right now.
    pub(crate) fn has_unfit(&self) -> bool {
        let state = self.state();
        let homeless = state.homeless.iter().zip(&state.classes);
        (homeless.filter(|(count, _)| **count > 0))
            .any(|(_, class)| class.holes > 0 || state.free_regions() > 1)
    }

    /// Includes slots pinned by readers. Exclude concurrent allocations if
    /// using this snapshot to truncate unused space at the end of the file.
    pub(crate) fn highest_region(&self) -> Option<u32> {
        self.state().active.last_key_value().map(|(&id, _)| id)
    }

    /// A slot of the smallest sufficient class.
    pub(crate) fn allocate(&self, len: u32) -> Result<Lease> {
        let mut state = self.state();
        let class = state.config.class_of(len);
        let region = match state.partial(class) {
            Some(region) => region,
            None if state.free_regions() > 1 => state.open(class),
            None => return Err(full()),
        };
        Ok(self.claim(&mut state, region, class))
    }

    /// Like [`Self::allocate`], but use the reserve if nothing else is left.
    /// Its slots fit any image that may use it.
    pub(crate) fn allocate_from_reserve(&self, len: u32) -> Result<Lease> {
        let error = match self.allocate(len) {
            Err(error) if len <= RESERVE_LIMIT => error,
            result => return result,
        };
        let mut state = self.state();
        let region = match state.reserve {
            Some(region) if state.fits(region, len) => region,
            None if state.free_regions() == 1 => {
                let limit = RESERVE_LIMIT.min(state.config.max_chunk);
                let class = state.config.class_of(limit);
                let region = state.open(class);
                state.set_reserve(Some(region));
                region
            }
            _ => return Err(error),
        };
        let own = state.config.class_of(len);
        Ok(self.claim(&mut state, region, own))
    }

    /// A slot of exactly this class in the reserve, for moving small chunks. Once
    /// the region that they leave is empty, that one is the reserve.
    pub(crate) fn exchange(&self, class: u8) -> Result<Lease> {
        let mut state = self.state();
        let len = state.config.slot_size(class);
        let region = match state.reserve {
            Some(region) if state.fits(region, len) => region,
            None if state.free_regions() == 1 => {
                let region = state.open(class);
                state.set_reserve(Some(region));
                region
            }
            _ => return Err(full()),
        };
        Ok(self.claim(&mut state, region, class))
    }

    /// A region with nothing but guests, while the only slots for them are in the
    /// reserve. It is worth using that, as this region then takes its place.
    pub(crate) fn stuck(&self) -> Option<Victim> {
        let state = self.state();
        // It may be in use already, if this was interrupted before.
        let reserve = state.reserve.map(|id| &state.active[&id]);
        if reserve.is_none() && state.free_regions() != 1 {
            return None;
        }
        let guests = state.guests.iter().filter(|(id, count)| {
            let region = &state.active[id];
            state.reserve != Some(**id)
                && region.used == **count
                && !region.closed
                && reserve.is_none_or(|r| r.class < region.class && r.holes() >= region.used)
        });
        let (&region, _) = guests.min_by_key(|(_, count)| **count)?;
        Some(Victim { region })
    }

    /// The smallest hole in an open region that fits `len` bytes, in a slot of
    /// its own class or one of up to `limit` bytes. Never opens a region.
    pub(crate) fn borrow(&self, len: u32, limit: u32) -> Result<Lease> {
        let mut state = self.state();
        let own = state.config.class_of(len);
        let region = (own..state.config.classes())
            .take_while(|&class| class == own || state.config.slot_size(class) <= limit)
            .find_map(|class| state.partial(class));
        let region = region.ok_or_else(full)?;
        Ok(self.claim(&mut state, region, own))
    }

    /// Rebuild a durable allocation of `len` bytes. Reject any overlap with another one. Slots
    /// of a class never overlap, and a region has only one class.
    pub(crate) fn reserve(&self, at: Position, len: u32) -> Result<Lease> {
        let mut state = self.state();
        let valid = at.region < state.config.regions
            && at.class < state.config.classes()
            && u32::from(at.slot) < state.config.slots(at.class)
            && len <= state.config.slot_size(at.class)
            && (state.active.get(&at.region))
                .is_none_or(|region| region.class == at.class && !region.holds(at.slot));
        if !valid {
            return Err(ThreeFsError::new(
                StatusCode::InvalidArgument,
                format!("invalid or overlapping extent {at:?}"),
            ));
        }
        if !state.active.contains_key(&at.region) {
            state.insert(at.region, at.class);
        }
        let own = state.config.class_of(len);
        Ok(self.claim_at(&mut state, at, own))
    }

    /// Call once after recovery, for a file that covers `regions`.
    pub(crate) fn recovered(&self, regions: u32) {
        let mut state = self.state();
        state.frontier = regions;
        let free: Vec<_> = (0..regions)
            .filter(|id| !state.active.contains_key(id))
            .collect();
        // Whatever they held is gone from the log, but not from the disk.
        state.stale.extend(free);
        if state.free_regions() == 0 {
            // The log does not say which one was the reserve. Any with small
            // slots serves, and most of all the emptiest.
            let limit = RESERVE_LIMIT.min(state.config.max_chunk);
            let class = state.config.class_of(limit);
            let emptiest = state.classes[usize::from(class)].partial.first();
            let region = emptiest.map(|(_, Reverse(region))| *region);
            state.set_reserve(region);
        }
    }

    fn claim(&self, state: &mut State, region: u32, own: u8) -> Lease {
        let region_state = state.active.get_mut(&region).expect("region in use");
        let at = Position {
            region,
            class: region_state.class,
            slot: region_state.hole(),
        };
        self.claim_at(state, at, own)
    }

    fn claim_at(&self, state: &mut State, position: Position, own: u8) -> Lease {
        state.change(position.region, |region| region.take(position.slot));
        state.used += 1;
        state.used_bytes += u64::from(state.config.slot_size(position.class));
        if own != position.class {
            *state.guests.entry(position.region).or_default() += 1;
            state.homeless[usize::from(own)] += 1;
        }
        Lease {
            allocator: self.clone(),
            position,
            own,
        }
    }

    /// The region that is cheapest to empty into holes of others, except the
    /// ones in `tried`. Each class offers its emptiest other region, if it is at most
    /// `level` eighths full. Prefer holes of the same class. With `spread`,
    /// slots of larger classes will do as well.
    pub(crate) fn victim(&self, level: Level, spread: bool, tried: &[u32]) -> Option<Victim> {
        let state = self.state();
        let mut larger = 0;
        let mut best: Option<(bool, u64, Victim)> = None;
        for (class, regions) in state.classes.iter().enumerate().rev() {
            larger += regions.holes;
            let mut untried = regions
                .partial
                .iter()
                .filter(|(_, id)| !tried.contains(&id.0));
            let Some(&(at, Reverse(id))) = untried.next() else {
                continue;
            };
            let region = &state.active[&id];
            let own = regions.holes - u64::from(region.holes());
            let others = larger - u64::from(region.holes());
            let widens = own < u64::from(region.used);
            if at > level || widens && !(spread && others >= region.used.into()) {
                continue;
            }
            let bytes = u64::from(region.used) * u64::from(state.config.slot_size(class as u8));
            if best.is_none_or(|(w, b, _)| (widens, bytes) < (w, b)) {
                best = Some((widens, bytes, Victim { region: id }));
            }
        }
        best.map(|(.., victim)| victim)
    }

    pub(crate) fn used_in(&self, region: u32) -> usize {
        let state = self.state();
        state.active.get(&region).map_or(0, |r| r.used as usize)
    }

    /// Keep others from filling a region while its chunks move out.
    pub(crate) fn close(&self, region: u32) -> Closed<'_> {
        let mut state = self.state();
        if state.active.contains_key(&region) {
            state.change(region, |r| r.closed = true);
        }
        Closed(self, region)
    }

    /// Whether some free region may still own disk blocks.
    pub(crate) fn is_stale(&self, more_than: usize) -> bool {
        self.state().stale.len() > more_than
    }

    /// Take a free region away until the caller returns it.
    pub(crate) fn take_stale(&self) -> Option<Stale<'_>> {
        let mut state = self.state();
        // The next one to be used comes last.
        let region = state.stale.pop_last()?;
        state.cleaning += 1;
        Some(Stale(self, region))
    }

    /// Forget about free regions from here on. The file no longer has them.
    pub(crate) fn truncated(&self, regions: u32) {
        let mut state = self.state();
        let gone = state.stale.split_off(&regions);
        state.clean.extend(gone);
    }
}

pub(crate) struct Closed<'a>(&'a Allocator, u32);

impl Drop for Closed<'_> {
    fn drop(&mut self) {
        let mut state = self.0.state();
        // Emptied and perhaps opened again since then.
        if state.active.contains_key(&self.1) {
            state.change(self.1, |r| r.closed = false);
        }
    }
}

pub(crate) struct Stale<'a>(&'a Allocator, pub(crate) u32);

impl Drop for Stale<'_> {
    fn drop(&mut self) {
        let mut state = self.0.state();
        state.cleaning -= 1;
        state.clean.insert(self.1);
    }
}

/// Single owner of a slot. Sharing happens at the chunk handle, so dropping
/// the last reader is sufficient to make a retired slot reusable.
pub(crate) struct Lease {
    allocator: Allocator,
    position: Position,
    /// The smallest class that would do.
    own: u8,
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
        let Position {
            region,
            class,
            slot,
        } = self.position;
        state.change(region, |r| r.release(slot));
        state.used -= 1;
        state.used_bytes -= u64::from(state.config.slot_size(class));
        if self.own != class {
            state.homeless[usize::from(self.own)] -= 1;
            let guests = state.guests.get_mut(&region).expect("counted guest");
            *guests -= 1;
            if *guests == 0 {
                state.guests.remove(&region);
            }
        }
        if state.active[&region].used > 0 {
            return;
        }
        if state.reserve == Some(region) {
            state.set_reserve(None);
        }
        state.change(region, |r| r.closed = true);
        state.active.remove(&region);
        state.stale.insert(region);
        // This is the reserve now.
        state.set_reserve(None);
    }
}

#[cfg(test)]
mod tests;
