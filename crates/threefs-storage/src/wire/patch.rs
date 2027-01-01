//! A change to parts of a large image, in place of the whole of it.
//!
//! The body ends with a step (u8), the base version and checksum, the new
//! version, length and checksum (u32 each), a u16 count of block checksums with
//! their numbers (u32 each), and a u8 count of ranges. Each range is a u32
//! offset, a u32 length and the bytes. All integers are in network byte order.
//!
//! The head answers whether it can patch a chunk (`Outline`) and works out the
//! resulting checksums (`Resolve`). Every hop answers `Unpatched` if it cannot
//! apply a patch. It has not changed anything then, and whoever asked sends the
//! complete image.

use bytes::{Buf, BufMut, Bytes, BytesMut};
use threefs_core::{ChunkVer, Result};

use super::{MAX_IMAGE, invalid};

/// The changes and their receipts are far below this.
const MAX_BLOCKS: usize = MAX_IMAGE / threefs_chunk::BLOCK;
const MAX_CHANGES: usize = 2;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PatchStep {
    /// Work out the checksums of the result. The only step without them.
    Resolve,
    Stage,
    Publish,
    /// Stage it, pass it on, and commit after the successor has.
    Forward,
    /// Like [`Prepare`](super::Request::Prepare).
    Prepare {
        attempt: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Patch {
    pub base: ChunkVer,
    pub base_checksum: u32,
    pub version: ChunkVer,
    pub len: u32,
    pub sums: Sums,
    /// In ascending order, without overlap.
    pub changes: Vec<(u32, Bytes)>,
}

/// What a patch leads to.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Sums {
    /// Of the whole image.
    pub checksum: u32,
    /// Of the blocks that changed.
    pub blocks: Vec<(u32, u32)>,
}

/// A clean, large, live image without its value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Outline {
    /// Header and receipts.
    pub prefix: super::Image,
    /// Of the whole image.
    pub checksum: u32,
}

impl Sums {
    pub(super) fn write(&self, out: &mut BytesMut) -> Result<()> {
        if self.blocks.len() > MAX_BLOCKS {
            return Err(invalid());
        }
        out.put_u32(self.checksum);
        out.put_u16(self.blocks.len() as u16);
        for (block, sum) in &self.blocks {
            out.put_u32(*block);
            out.put_u32(*sum);
        }
        Ok(())
    }

    pub(super) fn read(input: &mut Bytes) -> Result<Self> {
        let checksum = input.try_get_u32().map_err(|_| invalid())?;
        let count = usize::from(input.try_get_u16().map_err(|_| invalid())?);
        if count > MAX_BLOCKS || input.len() < 8 * count {
            return Err(invalid());
        }
        let blocks = (0..count).map(|_| (input.get_u32(), input.get_u32()));
        let blocks = blocks.collect();
        Ok(Self { checksum, blocks })
    }
}

impl Patch {
    /// The bytes that change.
    pub fn size(&self) -> usize {
        self.changes.iter().map(|(_, data)| data.len()).sum()
    }

    /// The form that the engine takes.
    pub fn slices(&self) -> Vec<(u32, &[u8])> {
        let changes = self.changes.iter();
        changes.map(|(at, data)| (*at, data.as_ref())).collect()
    }

    pub(super) fn encoded_len(&self) -> usize {
        32 + 8 * (self.sums.blocks.len() + self.changes.len()) + self.size()
    }

    pub(super) fn write(&self, step: PatchStep, out: &mut BytesMut) -> Result<()> {
        if self.changes.is_empty() || self.changes.len() > MAX_CHANGES || self.size() > MAX_IMAGE {
            return Err(invalid());
        }
        out.put_u8(match step {
            PatchStep::Resolve => 0,
            PatchStep::Stage => 1,
            PatchStep::Publish => 2,
            PatchStep::Forward => 3,
            PatchStep::Prepare { .. } => 4,
        });
        out.put_u32(self.base.get());
        out.put_u32(self.base_checksum);
        out.put_u32(self.version.get());
        out.put_u32(self.len);
        self.sums.write(out)?;
        out.put_u8(self.changes.len() as u8);
        for (at, data) in &self.changes {
            out.put_u32(*at);
            out.put_u32(data.len() as u32);
            out.extend_from_slice(data);
        }
        Ok(())
    }

    /// Whether the step is one that writes. `body` begins with the key.
    pub(super) fn writes(body: &[u8]) -> bool {
        let key = body.first_chunk().map_or(0, |len| u16::from_be_bytes(*len));
        matches!(body.get(2 + usize::from(key)), Some(1 | 2 | 4))
    }

    /// `attempt` is that of the packet's header.
    pub(super) fn read(input: &mut Bytes, attempt: u64) -> Result<(PatchStep, Self)> {
        if input.len() < 17 {
            return Err(invalid());
        }
        let step = match input.get_u8() {
            0 => PatchStep::Resolve,
            1 => PatchStep::Stage,
            2 => PatchStep::Publish,
            3 => PatchStep::Forward,
            4 => PatchStep::Prepare { attempt },
            _ => return Err(invalid()),
        };
        let base = ChunkVer(input.get_u32());
        let base_checksum = input.get_u32();
        let version = ChunkVer(input.get_u32());
        let len = input.get_u32();
        let sums = Sums::read(input)?;
        let count = usize::from(input.try_get_u8().map_err(|_| invalid())?);
        if !(1..=MAX_CHANGES).contains(&count)
            || len as usize > MAX_IMAGE
            || base.get() == 0
            || base.get().checked_add(1) != Some(version.get())
        {
            return Err(invalid());
        }
        let mut changes = Vec::with_capacity(count);
        for _ in 0..count {
            let at = input.try_get_u32().map_err(|_| invalid())?;
            let size = input.try_get_u32().map_err(|_| invalid())? as usize;
            if size > input.len() {
                return Err(invalid());
            }
            changes.push((at, input.split_to(size)));
        }
        let patch = Self {
            base,
            base_checksum,
            version,
            len,
            sums,
            changes,
        };
        Ok((step, patch))
    }
}
