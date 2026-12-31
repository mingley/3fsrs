//! How a target divides its space. The extent file consists of regions of equal
//! size. A region in use belongs to one size class and is cut into slots of
//! that size. Everything here follows from [`EngineConfig`], so only that has
//! to be stored.
//!
//! Classes are multiples of 4 KiB up to 64 KiB, and then sixteen even steps for
//! each doubling. So a slot above 64 KiB is less than 1/16 larger than the
//! smallest chunk that needs it. The largest chunk is a class of its own.
//!
//! A region is at least sixteen times as large as the largest chunk. What is
//! left at its end is thus at most about 5%, and typically far less. Larger
//! regions would waste less there, but a target with few of them could not give
//! one to each class that it needs.

use threefs_core::Result;

use crate::allocator::Position;
use crate::invalid;

/// The unit of all slots, and the smallest one.
pub const PAGE: u32 = 4096;
const MAX_CHUNK: u32 = 64 << 20;
/// Classes that are multiples of a page, and steps for each doubling above.
const STEPS: u32 = 16;
const MIN_REGION: u64 = 1 << 20;
/// A slot number has to fit into 16 bits.
const MAX_REGION: u64 = PAGE as u64 * (1 << 16);

/// Fixed when a directory is first opened.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EngineConfig {
    /// The largest chunk, a multiple of 4 KiB up to 64 MiB.
    pub max_chunk: u32,
    /// At least two. One of them is a reserve, see
    /// [`ChunkEngine::put_from_reserve`](crate::ChunkEngine::put_from_reserve).
    pub regions: u32,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self::with_capacity(64 << 10, 16 << 30).expect("valid layout")
    }
}

impl EngineConfig {
    /// As many regions as fit into `bytes`.
    pub fn with_capacity(max_chunk: u32, bytes: u64) -> Result<Self> {
        let mut config = Self {
            max_chunk,
            regions: 2,
        };
        config.validate()?;
        let regions = bytes / config.region_size();
        config.regions = u32::try_from(regions).map_err(|_| invalid("too many regions"))?;
        config.validate()?;
        Ok(config)
    }

    pub fn region_size(self) -> u64 {
        (u64::from(self.max_chunk) * u64::from(STEPS))
            .next_power_of_two()
            .clamp(MIN_REGION, MAX_REGION)
    }

    pub fn is_valid(self) -> bool {
        self.max_chunk.is_multiple_of(PAGE)
            && (PAGE..=MAX_CHUNK).contains(&self.max_chunk)
            && self.regions >= 2
            && u64::from(self.regions) <= i64::MAX as u64 / self.region_size()
    }

    pub(crate) fn validate(self) -> Result<()> {
        if !self.is_valid() {
            return Err(invalid("invalid largest chunk or number of regions"));
        }
        Ok(())
    }

    /// The smallest class that holds `len` bytes. These must fit into the
    /// largest one. The result is the same for every layout with that property.
    pub fn class_of(self, len: u32) -> u8 {
        debug_assert!(len <= self.max_chunk);
        let pages = len.div_ceil(PAGE).max(1);
        if pages <= STEPS {
            return (pages - 1) as u8;
        }
        // The power of two below, for which the steps have the size `step`.
        let doubling = (pages - 1).ilog2() - STEPS.ilog2();
        let step = 1 << doubling;
        let steps = (pages - (STEPS << doubling)).div_ceil(step);
        (STEPS + doubling * STEPS + steps - 1) as u8
    }

    pub(crate) fn classes(self) -> u8 {
        self.class_of(self.max_chunk) + 1
    }

    /// Bytes of one slot. Only the largest class can be cut short.
    pub fn slot_size(self, class: u8) -> u32 {
        let class = u32::from(class);
        let pages = match class.checked_sub(STEPS) {
            None => class + 1,
            Some(above) => (STEPS + above % STEPS + 1) << (above / STEPS),
        };
        (pages * PAGE).min(self.max_chunk)
    }

    pub(crate) fn slots(self, class: u8) -> u32 {
        (self.region_size() / u64::from(self.slot_size(class))) as u32
    }

    /// Where a slot begins in the extent file.
    pub fn offset(self, at: Position) -> u64 {
        u64::from(at.region) * self.region_size()
            + u64::from(at.slot) * u64::from(self.slot_size(at.class))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_smallest_sufficient_class_wastes_little() {
        let kib = |n: u32| n << 10;
        for max_chunk in [4, 8, 20, 64, 68, 256, 516, 1000, 1024, 65536].map(kib) {
            let config = EngineConfig {
                max_chunk,
                regions: 2,
            };
            assert!(config.is_valid());
            let sizes: Vec<_> = (0..config.classes()).map(|c| config.slot_size(c)).collect();
            assert!(sizes.is_sorted_by(|a, b| a < b));
            assert_eq!(*sizes.last().unwrap(), max_chunk);
            assert!(sizes.iter().all(|s| s.is_multiple_of(PAGE)));
            assert_eq!(config.class_of(0), 0);
            for (class, &size) in sizes.iter().enumerate() {
                let smaller = class.checked_sub(1).map_or(0, |below| sizes[below]);
                for len in [smaller + 1, size] {
                    assert_eq!(usize::from(config.class_of(len)), class, "{len} bytes");
                }
                let waste = size - smaller - 1;
                assert!(
                    waste < PAGE.max(size.div_ceil(17)),
                    "{size} after {smaller}"
                );
                let slots = u64::from(config.slots(class as u8));
                assert!((4..=1 << 16).contains(&slots));
                let tail = config.region_size() - slots * u64::from(size);
                if max_chunk <= kib(1024) {
                    assert!(tail * 19 <= config.region_size(), "{tail} after {size}");
                }
            }
        }
        for (max_chunk, regions) in [(0, 2), (4095, 2), (6144, 2), (4096, 1), (68 << 20, 2)] {
            assert!(!EngineConfig { max_chunk, regions }.is_valid());
        }
        assert_eq!(EngineConfig::default().region_size(), 1 << 20);
        let default = EngineConfig::with_capacity(1 << 20, 16 << 30).unwrap();
        assert_eq!((default.region_size(), default.regions), (16 << 20, 1024));
        assert_eq!(
            default.slot_size(default.class_of((512 << 10) + 74)),
            544 << 10
        );
    }
}
