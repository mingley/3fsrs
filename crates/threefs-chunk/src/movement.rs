//! Finding room, by moving chunks if necessary, and giving back what is free.
//!
//! A write that finds no slot first waits for whoever is making room already.
//! Then it writes the deferred commits, looks at slightly larger slots, moves
//! small chunks out of larger ones, and empties a few sparsely used regions. Only then does it take any larger slot,
//! and if there is none, the disk is full. If chunks in use were in the way, it
//! tries again for a moment first.
//!
//! One thread moves chunks at a time. It never waits for the owner of a key,
//! who may be waiting for room himself. It leaves the region alone instead.
//! Copies go into holes of regions in use, so moving always makes progress and
//! never needs the space that it is meant to find. The one exception uses the
//! reserve for a moment, see `exchange`.
//!
//! What moves is an extent. A patched chunk has several, perhaps some of them in
//! one region. Those move together, the others stay.
//!
//! A region gives its blocks back only while it is free. It becomes free when
//! its last slot does, which the engine allows only once the log no longer
//! refers to that slot, not even after a crash. If a log write fails, that is
//! uncertain, so its slots stay in use, and a failed engine releases nothing.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::Duration;

use threefs_core::{ChunkId, Result, StatusCode};

use crate::allocator::{Allocator, Lease, Victim};
use crate::checkpoint::Metadata;
#[cfg(test)]
use crate::crash_tests;
use crate::patch::Slot;
use crate::wal::Record;
use crate::{Chunk, ChunkEngine, Position, Publication, Storage};

/// Regions that a single write empties at most. It may need two, if the first
/// one becomes the reserve.
const MAX_VICTIMS: usize = 4;
/// How often a write waits in case that chunks in use are what keeps it from
/// making room. The pauses double and add up to a quarter of a second.
const PAUSES: u32 = 7;
/// Chunks and bytes that share two syncs while they move. Their keys cannot be
/// written meanwhile.
const BATCH_CHUNKS: usize = 64;
const BATCH_BYTES: u64 = 4 << 20;
/// Compaction leaves regions alone that are more than half full. Emptying them
/// would copy more than it gains.
const SPARSE: u32 = 4;
const ANY: u32 = u32::MAX;
/// Even a small store keeps this much. Punching and refilling costs more.
const IDLE_BYTES: u64 = 64 << 20;
/// Free regions that a pass in the foreground gives back.
const RELEASE: u32 = 64;

fn is_full<T>(result: &Result<T>) -> bool {
    matches!(result, Err(error) if error.code() == StatusCode::NoSpace)
}

/// The first slot of a region, whatever its class is.
fn begin(region: u32) -> Position {
    Position {
        region,
        class: 0,
        slot: 0,
    }
}

/// Collect the extents of each chunk, in the order of the first ones.
fn group<'a>(
    extents: impl Iterator<Item = (&'a Position, &'a ChunkId)>,
) -> Vec<(ChunkId, Vec<Position>)> {
    let mut groups: Vec<(ChunkId, Vec<Position>)> = Vec::new();
    let mut known = HashMap::new();
    for (at, id) in extents {
        let n = *known.entry(id).or_insert(groups.len());
        if n == groups.len() {
            groups.push((id.clone(), Vec::new()));
        }
        groups[n].1.push(*at);
    }
    groups
}

impl Storage {
    /// Give the blocks of up to `limit` free regions back to the file system,
    /// as long as there are more than `keep` of them.
    pub(crate) fn release_blocks(
        &self,
        metadata: &Metadata,
        limit: u32,
        keep: usize,
    ) -> Result<()> {
        for _ in 0..limit {
            if !self.allocator.is_stale(keep) {
                break;
            }
            // One at a time, so that writes can get at the space in between.
            let _moving = self.moving.lock().unwrap();
            // Regions that became free before a failure are still free after it,
            // but the disk is better left alone.
            metadata.ensure_healthy()?;
            if metadata.stop.load(Ordering::Acquire) {
                break;
            }
            let Some(region) = self.allocator.take_stale() else {
                break;
            };
            let size = self.config.region_size();
            self.file.punch(u64::from(region.1) * size, size)?;
            #[cfg(test)]
            crash_tests::cut("punched");
        }
        Ok(())
    }
}

impl ChunkEngine {
    /// Free regions that keep their blocks while the engine is busy, as they
    /// are likely to be used again soon.
    pub(crate) fn stale_limit(&self) -> usize {
        let config = self.storage.config;
        let least = (IDLE_BYTES / config.region_size()).max(4);
        (config.regions as usize / 16).max(least as usize)
    }

    /// Claim a slot for a new version.
    pub(crate) fn allocate(&self, len: u32, reserve: bool) -> Result<Lease> {
        let mut lease = self.claim(len, reserve);
        for attempt in 0..=PAUSES {
            if !is_full(&lease) {
                return lease;
            }
            if attempt > 0 {
                // Everything that could move was in use for the moment.
                thread::sleep(Duration::from_millis(1 << attempt));
            }
            let blocked;
            (lease, blocked) = self.make_room(len, reserve)?;
            if !blocked {
                break;
            }
        }
        lease
    }

    /// Claim a slot that is free right now.
    pub(crate) fn claim(&self, len: u32, reserve: bool) -> Result<Lease> {
        self.storage.claim(|slots| match reserve {
            true => slots.allocate_from_reserve(len),
            false => slots.allocate(len),
        })
    }

    /// Claim a slot at any price. If there is none, also return whether another
    /// try could find one.
    fn make_room(&self, len: u32, reserve: bool) -> Result<(Result<Lease>, bool)> {
        self.ensure_healthy()?;
        let _moving = self.storage.moving.lock().unwrap();
        // Space held only for deferred commits is not lost.
        self.flush()?;
        let lease = self.claim(len, reserve);
        if !is_full(&lease) {
            return Ok((lease, false));
        }
        // Up to a quarter larger. The reserve is for data that has to go
        // somewhere at once.
        let borrow = |limit| self.storage.claim(|slots| slots.borrow(len, limit));
        let lease = borrow(if reserve { ANY } else { len + len / 4 });
        if !is_full(&lease) {
            return Ok((lease, false));
        }
        // Small chunks may sit in slots like this one, or in the way of others.
        if self.fit()? > 0 {
            let lease = self.claim(len, reserve);
            if !is_full(&lease) {
                return Ok((lease, false));
            }
        }
        let mut tried = Vec::new();
        while tried.len() < MAX_VICTIMS {
            let slots = &self.storage.allocator;
            let Some(victim) = slots.victim(ANY, true, &tried) else {
                break;
            };
            tried.push(victim.region);
            self.empty(victim, |slots, len| slots.borrow(len, ANY))?;
            let lease = self.claim(len, reserve);
            if !is_full(&lease) {
                return Ok((lease, false));
            }
        }
        Ok((borrow(ANY), !tried.is_empty()))
    }

    /// Move every chunk out of a region, unless some part of it is in use for
    /// something else. Returns how many moved. The caller holds `moving`.
    fn empty(
        &self,
        Victim { region }: Victim,
        claim: impl Fn(&Allocator, u32) -> Result<Lease>,
    ) -> Result<usize> {
        let _closed = self.storage.allocator.close(region);
        {
            // Slots of old readers and staged or unpublished chunks stay. Find
            // that out before copying anything.
            let index = self.metadata.index.read().unwrap();
            let slots = index.locations.range(begin(region)..begin(region + 1));
            let movable = |(at, id): (&Position, &ChunkId)| {
                (index.committed.get(id)).is_some_and(|c| c.meta.extent_at(*at).is_some())
                    && !index.pending.contains_key(id)
            };
            let movable = slots.filter(|entry| movable(*entry)).count();
            if movable != self.storage.allocator.used_in(region) {
                return Ok(0);
            }
        }
        let mut moved = 0;
        loop {
            let batch: Vec<_> = {
                let index = self.metadata.index.read().unwrap();
                let slots = index.locations.range(begin(region)..begin(region + 1));
                group(slots.take(BATCH_CHUNKS))
            };
            if batch.is_empty() {
                return Ok(moved);
            }
            let count = self.relocate(&batch, &claim)?;
            moved += count;
            if count == 0 {
                return Ok(moved);
            }
        }
    }

    /// Copy extents to where `claim` says and log all moves together. Stop at the
    /// first chunk that is busy, damaged or finds no place. Returns how many
    /// chunks moved.
    fn relocate(
        &self,
        batch: &[(ChunkId, Vec<Position>)],
        claim: impl Fn(&Allocator, u32) -> Result<Lease>,
    ) -> Result<usize> {
        self.ensure_healthy()?;
        let mut keys = Vec::new();
        let mut moves: Vec<Publication> = Vec::new();
        let mut bytes = 0;
        for (id, extents) in batch {
            let Some(key) = self.keys.try_lock(id) else {
                break;
            };
            keys.push(key);
            let Some(old) = self.movable(extents, id) else {
                break;
            };
            if bytes > 0 && bytes + u64::from(old.meta.len) > BATCH_BYTES {
                break;
            }
            let sizes = extents.iter().filter_map(|at| old.meta.extent_at(*at));
            let leases = sizes.map(|len| self.storage.claim(|slots| claim(slots, len)));
            let leases: Result<Vec<_>> = leases.collect();
            if is_full(&leases) {
                break;
            }
            let leases = leases?;
            // An unreadable chunk is no reason to fail a write of another one.
            let Ok(data) = old.read() else {
                break;
            };
            bytes += u64::from(old.meta.len);
            let new = self.copy_extents(&old, extents, leases, &data)?;
            moves.push(Publication {
                record: Record::Move(new.meta.clone()),
                chunk: Some(new),
            });
        }
        let count = moves.len();
        if count > 0 {
            self.sync_data()?;
            self.log(moves)?;
        }
        Ok(count)
    }

    /// Write some extents of a chunk to other slots, without syncing them.
    /// `data` is its verified content. An extent gets what is visible now in its
    /// ranges, not what newer layers hide. Only the former was verified, and
    /// both make the same chunk.
    fn copy_extents(
        &self,
        old: &Chunk,
        extents: &[Position],
        leases: Vec<Lease>,
        data: &[u8],
    ) -> Result<Arc<Chunk>> {
        let (mut meta, mut base) = (old.meta.clone(), old.base.clone());
        let mut upper: Vec<Arc<Slot>> = old.upper.clone();
        for (from, lease) in extents.iter().zip(leases) {
            let to = lease.position();
            if old.meta.position == *from {
                base = (self.storage).write_slot(&data[..meta.base_len as usize], lease)?;
                meta.position = to;
                continue;
            }
            let n = old.meta.layers.iter().position(|l| l.position == *from);
            let n = n.expect("extent of this chunk");
            let parts = meta.layers[n].ranges;
            let parts = parts.map(|(start, len)| &data[start as usize..(start + len) as usize]);
            upper[n] = self.storage.write_slot(&parts.concat(), lease)?;
            meta.layers[n].position = to;
        }
        Ok(self.storage.chunk(meta, base, upper, true))
    }

    /// The caller owns the key.
    fn movable(&self, extents: &[Position], id: &ChunkId) -> Option<Arc<Chunk>> {
        let index = self.metadata.index.read().unwrap();
        let chunk = index.committed.get(id)?;
        let present = |at: &Position| chunk.meta.extent_at(*at).is_some();
        let movable = extents.iter().all(present) && !index.pending.contains_key(id);
        movable.then(|| chunk.clone())
    }

    /// Whether [`Self::tidy`] has anything to do.
    pub fn is_untidy(&self) -> bool {
        self.deferred_commits() > 0
            || self.storage.allocator.is_stale(0)
            || self.storage.allocator.has_unfit()
            || self.storage.allocator.stuck().is_some()
            || self.storage.allocator.victim(SPARSE, false, &[]).is_some()
    }

    /// Maintenance for a quiet moment. Write the deferred commits, move chunks out
    /// of slots that are too large for them, empty one sparsely used region and give back the blocks of some free ones.
    pub fn tidy(&self) -> Result<()> {
        self.flush()?;
        {
            let _moving = self.storage.moving.lock().unwrap();
            self.fit()?;
            if let Some(victim) = self.storage.allocator.victim(SPARSE, false, &[]) {
                self.empty(victim, |slots, len| slots.borrow(len, ANY))?;
            }
        }
        self.storage.release_blocks(&self.metadata, RELEASE, 0)
    }

    /// Empty all sparsely used regions, move chunks out of slots that are too
    /// large for them, and give free space back to the file system. Foreground
    /// writes keep running. Returns how many chunks moved.
    pub fn compact_once(&self) -> Result<usize> {
        // Give back what only deferred commits hold.
        self.flush()?;
        let mut moved = {
            let _moving = self.storage.moving.lock().unwrap();
            self.fit()?
        };
        let mut tried = Vec::new();
        loop {
            let _moving = self.storage.moving.lock().unwrap();
            let slots = &self.storage.allocator;
            let Some(victim) = slots.victim(SPARSE, false, &tried) else {
                break;
            };
            tried.push(victim.region);
            moved += self.empty(victim, |slots, len| slots.borrow(len, ANY))?;
        }
        self.storage.release_blocks(&self.metadata, u32::MAX, 0)?;
        self.truncate()?;
        Ok(moved)
    }

    /// Give chunks in borrowed slots one of their own size, as far as there are
    /// any. Otherwise a few small ones could keep a region from everyone else for
    /// good. The caller holds `moving`.
    fn fit(&self) -> Result<usize> {
        let config = self.storage.config;
        let mut moved = 0;
        if !self.storage.allocator.has_unfit() {
            moved += self.exchange()?;
        }
        for region in self.storage.allocator.with_guests() {
            if !self.storage.allocator.has_unfit() {
                break;
            }
            let guests: Vec<_> = {
                let index = self.metadata.index.read().unwrap();
                let slots = index.locations.range(begin(region)..begin(region + 1));
                let unfit = |(at, id): &(&Position, &ChunkId)| {
                    let chunk = index.committed.get(id);
                    let len = chunk.and_then(|c| c.meta.extent_at(**at));
                    len.is_some_and(|len| config.class_of(len) != at.class)
                };
                group(slots.filter(unfit))
            };
            let mut rest = &guests[..];
            while !rest.is_empty() {
                let batch = &rest[..rest.len().min(BATCH_CHUNKS)];
                let count = self.relocate(batch, Allocator::allocate)?;
                moved += count;
                // The one after those was busy, or found no slot.
                rest = &rest[count + usize::from(count < batch.len())..];
            }
        }
        Ok(moved)
    }

    /// If small chunks fill up regions of larger slots, none of their own size
    /// is left and neither is a free region, then swap one of these regions for
    /// the reserve. In the end both are as good as before, and there are small
    /// slots for the rest. The caller holds `moving`.
    fn exchange(&self) -> Result<usize> {
        let config = self.storage.config;
        let Some(victim) = self.storage.allocator.stuck() else {
            return Ok(0);
        };
        let (count, own) = {
            let index = self.metadata.index.read().unwrap();
            let slots = (index.locations).range(begin(victim.region)..begin(victim.region + 1));
            let sizes = slots.filter_map(|(at, id)| index.committed.get(id)?.meta.extent_at(*at));
            sizes.fold((0, 0), |(count, own), len| {
                (count + 1, own.max(config.class_of(len)))
            })
        };
        if count == 0 || count > config.slots(own) {
            return Ok(0);
        }
        self.empty(victim, |slots, _| slots.exchange(own))
    }

    /// Cut free regions off the end of the file.
    fn truncate(&self) -> Result<()> {
        // Only regions with no leases, including on retired versions.
        // No slot can be claimed until the new length is durable.
        let _layout = self.storage.layout.write().unwrap();
        self.ensure_healthy()?;
        let regions = self.storage.allocator.highest_region().map_or(0, |n| n + 1);
        let end = u64::from(regions) * self.storage.config.region_size();
        if self.storage.file.metadata()?.len() > end {
            self.storage.len.store(end, Ordering::Release);
            self.storage.file.set_len(end)?;
            self.storage.allocator.truncated(regions);
            #[cfg(test)]
            crash_tests::cut("truncated");
            // The kernel reports a writeback error to one sync only. Were this
            // one separate, it could consume the loss of a concurrent write.
            self.sync_data()?;
            #[cfg(test)]
            crash_tests::cut("truncate_synced");
        }
        Ok(())
    }
}
