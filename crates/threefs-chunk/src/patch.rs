//! Small overwrites that leave most of a chunk where it is.
//!
//! A patched version is its base extent with up to [`MAX_LAYERS`] layers on
//! top. Each layer is one more slot. It holds the bytes that one overwrite
//! changed, in one or two ranges. Where layers overlap, the newest counts.
//! Nothing is ever changed in place, so older versions stay readable and share
//! these extents. A slot is free once no version refers to it, by the same rules
//! as the slot of a whole chunk.
//!
//! The checksum in the metadata is still that of the complete chunk. Whoever
//! asks for a patch states it, usually from [`Chunk::patched_sums`], which looks
//! at the changed blocks only. It is right for this base alone, so the patch
//! names the version and checksum of its base, and any other base is refused.
//! Damage in the unchanged parts stays as detectable as it was.
//!
//! A chunk with many layers is written whole again by the next patch.

use std::ops::Range;
use std::sync::Arc;

use threefs_core::{ChunkId, ChunkVer, Result, StatusCode, ThreeFsError, crc32c, crc32c_combine};

use crate::allocator::{Lease, Position};
use crate::chunk::{BLOCK, BlockSums, Chunk};
use crate::wal::{self, PatchRecord, Record};
use crate::{ChunkEngine, ChunkMeta, Prepared, Publication, corrupt, invalid, missing};

/// More layers save writing and cost memory and work for reads.
pub const MAX_LAYERS: usize = 8;
const _: () = assert!(MAX_LAYERS <= wal::MAX_LAYERS);

/// A slot in use. The versions of a chunk that need it share it.
#[derive(Debug)]
pub(crate) struct Slot {
    pub(crate) offset: u64,
    pub(crate) _lease: Lease,
}

/// Bytes of one overwrite. Its slot holds the ranges one after the other.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Layer {
    pub position: Position,
    /// Start in the chunk and length. The second may be empty.
    pub ranges: [(u32, u32); 2],
}

impl Layer {
    pub(crate) fn size(&self) -> u32 {
        self.ranges[0].1 + self.ranges[1].1
    }

    /// The length of a chunk of `len` bytes after this overwrite. `None` if it
    /// is not a valid one.
    pub(crate) fn extend(&self, len: u32) -> Option<u32> {
        let [first, second] = self.ranges;
        let end = |(start, len): (u32, u32)| start.checked_add(len);
        let last = if second.1 == 0 { first } else { second };
        let valid = first.1 > 0
            && (second.1 == 0 || end(first)? <= second.0)
            && first.0 <= len
            && last.0 <= len
            && self.ranges[0].1.checked_add(self.ranges[1].1).is_some();
        valid.then_some(len.max(end(last)?))
    }
}

/// The version that a patch applies to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Base {
    version: ChunkVer,
    checksum: u32,
}

/// An overwrite of parts of the committed version.
#[derive(Clone, Copy, Debug)]
pub struct Patch<'a> {
    /// The version to change, and its checksum.
    pub base: ChunkVer,
    pub base_checksum: u32,
    pub version: ChunkVer,
    /// Length and checksum of the complete result. The caller vouches for the
    /// checksum. Reads fail if it is wrong.
    pub len: u32,
    pub checksum: u32,
    /// One or two ranges in ascending order without overlap. They may extend the
    /// chunk, but not leave a gap.
    pub changes: &'a [(u32, &'a [u8])],
}

impl Patch<'_> {
    pub(crate) fn base(&self) -> Base {
        Base {
            version: self.base,
            checksum: self.base_checksum,
        }
    }

    fn layer(&self, position: Position) -> Result<Layer> {
        if self.changes.len() > 2 {
            return Err(invalid("patch has too many ranges"));
        }
        let mut ranges = [(0, 0); 2];
        for (range, (start, data)) in ranges.iter_mut().zip(self.changes) {
            let len = u32::try_from(data.len()).map_err(|_| invalid("patch is too long"))?;
            *range = (*start, len);
        }
        Ok(Layer { position, ranges })
    }
}

fn overlap(a: &Range<usize>, b: &Range<usize>) -> Range<usize> {
    let start = a.start.max(b.start);
    start..a.end.min(b.end).max(start)
}

impl Chunk {
    /// Where the whole range lies in the file, if it is in one piece.
    pub(crate) fn contiguous(&self, range: &Range<usize>) -> Option<u64> {
        let at = |slot: &Slot| Some(slot.offset + range.start as u64);
        for (layer, slot) in self.meta.layers.iter().zip(&self.upper).rev() {
            let mut skip = 0;
            for (start, len) in layer.ranges {
                let part = start as usize..(start + len) as usize;
                let common = overlap(range, &part);
                if common == *range && !range.is_empty() {
                    return Some(slot.offset + u64::from(skip) + (range.start - part.start) as u64);
                }
                if !common.is_empty() {
                    return None;
                }
                skip += len;
            }
        }
        at(&self.base)
    }

    /// The range as positions in the file with the bytes to find there.
    pub(crate) fn pieces(&self, range: Range<usize>) -> Vec<(u64, Range<usize>)> {
        let mut pieces = Vec::new();
        let mut open = vec![range];
        for (layer, slot) in self.meta.layers.iter().zip(&self.upper).rev() {
            let mut skip = 0;
            for (start, len) in layer.ranges {
                let part = start as usize..(start + len) as usize;
                for range in std::mem::take(&mut open) {
                    let common = overlap(&range, &part);
                    if common.is_empty() {
                        open.push(range);
                        continue;
                    }
                    let at = slot.offset + u64::from(skip) + (common.start - part.start) as u64;
                    let rest = [range.start..common.start, common.end..range.end];
                    open.extend(rest.into_iter().filter(|r| !r.is_empty()));
                    pieces.push((at, common));
                }
                skip += len;
            }
        }
        let base = |range: Range<usize>| (self.base.offset + range.start as u64, range);
        pieces.extend(open.into_iter().map(base));
        pieces
    }

    /// The ranges of all layers, oldest first, with their positions in the file.
    pub(crate) fn changes(&self) -> impl Iterator<Item = (u64, Range<usize>)> + '_ {
        let layers = self.meta.layers.iter().zip(&self.upper);
        layers.flat_map(|(layer, slot)| {
            let [first, second] = layer.ranges;
            let skips = [0, first.1];
            let ranges = [first, second].into_iter().zip(skips);
            ranges
                .filter(|((_, len), _)| *len > 0)
                .map(|((start, len), skip)| {
                    let part = start as usize..(start + len) as usize;
                    (slot.offset + u64::from(skip), part)
                })
        })
    }

    /// How many extents were written on top of the first one.
    pub fn layers(&self) -> usize {
        self.meta.layers.len()
    }

    /// The table of block checksums after an overwrite of this chunk. Reads and
    /// verifies the old bytes of blocks that change in part. The ranges are
    /// those of [`Patch::changes`].
    pub fn patched_sums(&self, sums: &BlockSums, changes: &[(u32, &[u8])]) -> Result<BlockSums> {
        let ends = changes.iter().map(|(at, data)| *at as usize + data.len());
        let len = ends.fold(self.meta.len as usize, usize::max);
        let mut changed: Vec<(u32, u32)> = Vec::new();
        for (at, data) in changes {
            let at = *at as usize;
            if data.is_empty() || at > self.meta.len as usize {
                return Err(invalid("patch is empty or leaves a gap"));
            }
            for block in at / BLOCK..(at + data.len()).div_ceil(BLOCK) {
                if changed.last().is_some_and(|last| last.0 == block as u32) {
                    continue;
                }
                let range = block * BLOCK..((block + 1) * BLOCK).min(len);
                let mut bytes = vec![0; range.len()];
                let covered = at <= range.start && at + data.len() >= range.end;
                if !covered && range.start < self.meta.len as usize {
                    let (_, old) = self.read_blocks(sums, range.start..range.start + 1)?;
                    bytes[..old.len()].copy_from_slice(&old);
                }
                overlay(&mut bytes, range.start, changes);
                changed.push((block as u32, crc32c(&bytes)));
            }
        }
        sums.replace(len as u32, &changed)
    }
}

/// Whether the chunk should rather be written whole than get this layer.
fn is_deep(current: &Chunk, layer: &Layer, patch: &Patch) -> bool {
    let layers = &current.meta.layers;
    let above = layers.iter().map(|l| u64::from(l.size())).sum::<u64>() + u64::from(layer.size());
    layers.len() >= MAX_LAYERS || above > u64::from(patch.len / 2)
}

/// Copy what falls into `out`, which begins at `start`.
fn overlay(out: &mut [u8], start: usize, changes: &[(u32, &[u8])]) {
    let range = start..start + out.len();
    for (at, data) in changes {
        let at = *at as usize;
        let common = overlap(&range, &(at..at + data.len()));
        if !common.is_empty() {
            out[common.start - start..common.end - start]
                .copy_from_slice(&data[common.start - at..common.end - at]);
        }
    }
}

impl BlockSums {
    /// The table for a chunk of `len` bytes, no less than now, in which only the
    /// given blocks changed. A chunk accepts it only if it agrees with the
    /// checksum of the whole.
    pub fn replace(&self, len: u32, changed: &[(u32, u32)]) -> Result<BlockSums> {
        let count = (len as usize).div_ceil(BLOCK);
        if len < self.len || changed.iter().any(|(block, _)| *block as usize >= count) {
            return Err(invalid("block checksums out of range"));
        }
        let mut sums = Vec::with_capacity(count);
        sums.extend_from_slice(&self.sums);
        sums.resize(count, 0);
        for (block, sum) in changed {
            sums[*block as usize] = *sum;
        }
        let mut left = len as usize;
        let checksum = sums.iter().fold(0, |whole, &sum| {
            let block = left.min(BLOCK);
            left -= block;
            crc32c_combine(whole, sum, block as u64)
        });
        let sums = sums.into();
        Ok(BlockSums {
            sums,
            len,
            checksum,
        })
    }

    /// The entries that differ from those of an older table.
    pub fn changes_since(&self, old: &BlockSums) -> Vec<(u32, u32)> {
        let entries = self.sums.iter().enumerate();
        let changed = entries.filter(|(n, sum)| old.sums.get(*n) != Some(sum));
        changed.map(|(n, sum)| (n as u32, *sum)).collect()
    }

    pub fn checksum(&self) -> u32 {
        self.checksum
    }
}

impl ChunkEngine {
    /// Overwrite parts of the committed version. Takes the space and the work of
    /// the changed bytes, except that every few patches one writes the chunk
    /// whole. Fails with `VersionMismatch` if the committed version is not the
    /// base, and with `ChecksumMismatch` if the chunk has to be written whole
    /// and is damaged. Neither changes anything.
    pub fn put_patch(&self, id: ChunkId, patch: &Patch) -> Result<Arc<Chunk>> {
        self.write_patch(id, patch, false)
    }

    /// Like [`Self::put_patch`], but only stage the result.
    pub fn stage_patch(&self, id: ChunkId, patch: &Patch) -> Result<Arc<Chunk>> {
        self.write_patch(id, patch, true)
    }

    fn write_patch(&self, id: ChunkId, patch: &Patch, pending: bool) -> Result<Arc<Chunk>> {
        self.ensure_healthy()?;
        let _key = self.keys.lock(&id);
        {
            let index = self.metadata.index.read().unwrap();
            index.validate_write(&id, patch.version)?;
        }
        let current = self.patchable(&id, patch.base())?;
        let prepared = self.persist_patch(&current, patch, |len| self.allocate(len, false))?;
        match prepared.base {
            Some(_) => {
                let (change, chunk) = self.patch_entry(&current, &prepared.chunk, pending)?;
                self.log(vec![change])?;
                Ok(chunk)
            }
            None => self.enter(prepared.chunk, pending),
        }
    }

    /// Like [`Self::prepare`], for a patch of the version that is committed now.
    pub fn prepare_patch(&self, id: &ChunkId, patch: &Patch) -> Result<Prepared> {
        self.ensure_healthy()?;
        let current = self.patchable(id, patch.base())?;
        self.persist_patch(&current, patch, |len| self.claim(len, false))
    }

    pub(crate) fn patchable(&self, id: &ChunkId, base: Base) -> Result<Arc<Chunk>> {
        let index = self.metadata.index.read().unwrap();
        let current = index.committed.get(id).ok_or_else(missing)?;
        if (current.meta.version, current.meta.checksum) != (base.version, base.checksum) {
            return Err(ThreeFsError::new(
                StatusCode::VersionMismatch,
                "patch of another version",
            ));
        }
        Ok(current.clone())
    }

    /// Write and sync the changed bytes, or the whole result if `current` has
    /// enough layers.
    fn persist_patch(
        &self,
        current: &Arc<Chunk>,
        patch: &Patch,
        allocate: impl Fn(u32) -> Result<Lease>,
    ) -> Result<Prepared> {
        let layer = self.check_patch(current, patch)?;
        let prepared = if is_deep(current, &layer, patch) {
            let old = &current.meta;
            let mut data = vec![0; patch.len as usize];
            current.read_into(&mut data[..old.len as usize])?;
            overlay(&mut data, 0, patch.changes);
            if crc32c(&data) != patch.checksum {
                return Err(corrupt("patch does not lead to its checksum"));
            }
            let lease = allocate(patch.len)?;
            let id = old.id.clone();
            let chunk = self.storage.write(id, patch.version, &data, lease)?;
            Prepared { chunk, base: None }
        } else {
            self.write_layer(current, patch, allocate(layer.size())?)?
        };
        self.sync_data()?;
        Ok(prepared)
    }

    /// The layer that `patch` adds, without its position.
    fn check_patch(&self, current: &Chunk, patch: &Patch) -> Result<Layer> {
        let old = &current.meta;
        let layer = patch.layer(old.position)?;
        if patch.version <= old.version
            || layer.extend(old.len) != Some(patch.len)
            || patch.len > self.storage.config.max_chunk
        {
            return Err(invalid("invalid patch"));
        }
        Ok(layer)
    }

    /// Write the changed bytes, but leave it to the caller to sync them.
    /// `None` if that takes more than a slot that is free right now.
    pub(crate) fn try_write_layer(&self, current: &Chunk, patch: &Patch) -> Option<Prepared> {
        let layer = self.check_patch(current, patch).ok()?;
        if is_deep(current, &layer, patch) {
            return None;
        }
        let lease = self.claim(layer.size(), false).ok()?;
        self.write_layer(current, patch, lease).ok()
    }

    fn write_layer(&self, current: &Chunk, patch: &Patch, lease: Lease) -> Result<Prepared> {
        let layer = patch.layer(lease.position())?;
        let slot = match patch.changes {
            [(_, data)] => self.storage.write_slot(data, lease)?,
            changes => {
                let parts: Vec<_> = changes.iter().map(|(_, data)| *data).collect();
                self.storage.write_slot(&parts.concat(), lease)?
            }
        };
        let result = (patch.version, patch.len, patch.checksum);
        Ok(Prepared {
            chunk: self.stack(current, layer, slot, result),
            base: Some(patch.base()),
        })
    }

    /// `current` with one more layer.
    fn stack(
        &self,
        current: &Chunk,
        layer: Layer,
        slot: Arc<Slot>,
        (version, len, checksum): (ChunkVer, u32, u32),
    ) -> Arc<Chunk> {
        let old = &current.meta;
        let meta = ChunkMeta {
            id: old.id.clone(),
            version,
            position: old.position,
            len,
            checksum,
            base_len: old.base_len,
            layers: old.layers.iter().copied().chain([layer]).collect(),
        };
        let upper = current.upper.iter().cloned().chain([slot]).collect();
        self.storage.chunk(meta, current.base.clone(), upper, true)
    }

    /// The change that puts the top layer of `patched` over `current`, which has
    /// the content that it was made for. The caller owns the key.
    pub(crate) fn patch_entry(
        &self,
        current: &Chunk,
        patched: &Chunk,
        pending: bool,
    ) -> Result<(Publication, Arc<Chunk>)> {
        let meta = &patched.meta;
        let (Some(&layer), Some(slot)) = (meta.layers.last(), patched.upper.last()) else {
            return Err(invalid("patch without a layer"));
        };
        let result = (meta.version, meta.len, meta.checksum);
        let chunk = self.stack(current, layer, slot.clone(), result);
        let record = Record::Patch(PatchRecord {
            id: meta.id.clone(),
            pending,
            base: current.meta.version,
            version: meta.version,
            len: meta.len,
            checksum: meta.checksum,
            layer,
        });
        let change = Publication {
            record,
            chunk: Some(chunk.clone()),
        };
        Ok((change, chunk))
    }
}

#[cfg(test)]
mod tests;
