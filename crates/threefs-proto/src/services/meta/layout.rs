//! Which chain stores each chunk of a file.
//!
//! A progressive layout starts on one chain and widens as the file grows.
//! With quota Q and growth G the widths are 1, G, G² and so on up to the
//! stripe size W. A stage of width N ends once every one of its chains holds Q
//! chunks, and each stage fills only the chains it adds. After Q × W chunks all
//! chains take turns. A small file therefore touches few chains, and chunks
//! never move when the file grows.

use threefs_core::{ChainTableId, ChainTableVersion, Result, StatusCode, ThreeFsError};

use super::wire::{Body, Reader, Writer};
use crate::invalid;

/// Most chains in one stripe.
pub const MAX_STRIPE: u32 = 4096;

/// A chain by its position in a chain table, counting from one. Positions
/// beyond the end of the table wrap around.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ChainRef {
    pub table: ChainTableId,
    pub table_version: ChainTableVersion,
    pub index: u32,
}

impl ChainRef {
    /// Zero-based position in a table of `chains` chains.
    #[must_use]
    pub fn position(&self, chains: usize) -> Option<usize> {
        (self.index as usize).checked_sub(1)?.checked_rem(chains)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ChainSelection {
    /// Only valid in a directory template. A new file gets its own chains.
    Unassigned,
    /// `stripe_size` consecutive table positions from `first`, shuffled by the
    /// seed unless it is zero.
    Range { first: u32, seed: u64 },
    /// Explicit table positions.
    List(Vec<u32>),
}

impl Body for ChainSelection {
    fn write(&self, out: &mut Writer) -> Result<()> {
        match self {
            Self::Unassigned => 0_u8.write(out),
            Self::Range { first, seed } => {
                1_u8.write(out)?;
                first.write(out)?;
                seed.write(out)
            }
            Self::List(chains) => {
                2_u8.write(out)?;
                chains.write(out)
            }
        }
    }

    fn read(input: &mut Reader) -> Result<Self> {
        Ok(match u8::read(input)? {
            0 => Self::Unassigned,
            1 => Self::Range {
                first: Body::read(input)?,
                seed: Body::read(input)?,
            },
            2 => Self::List(Body::read(input)?),
            _ => return Err(invalid("unknown chain selection")),
        })
    }

    #[cfg(test)]
    fn sample(seed: &mut crate::services::golden::Seed) -> Self {
        match seed.pick(3) {
            0 => Self::Unassigned,
            1 => Self::Range {
                first: Body::sample(seed),
                seed: Body::sample(seed),
            },
            _ => Self::List(Body::sample(seed)),
        }
    }
}

/// Default for new file systems.
pub const DEFAULT_CHUNK: u32 = 512 << 10;
/// The largest value that a storage target can hold together with its retry
/// receipts. `threefs_storage::MAX_VALUE` has to stay at or above it.
pub const MAX_CHUNK: u32 = (1 << 20) - (16 << 10);

message! {
    /// `progressive_quota` and `progressive_growth` are both zero for a plain
    /// round robin over the full stripe.
    Layout {
        table: ChainTableId,
        table_version: ChainTableVersion,
        chunk_size: u32,
        stripe_size: u32,
        version: u16,
        progressive_quota: u8,
        progressive_growth: u8,
        chains: ChainSelection,
    }
}

fn bad(message: &str) -> ThreeFsError {
    ThreeFsError::new(StatusCode::InvalidArgument, format!("layout: {message}"))
}

impl Layout {
    /// A directory template for progressive files, 8 chunks per chain and a
    /// growth of 4. A file under `8 * chunk_size` uses a single chain.
    #[must_use]
    pub fn template(table: ChainTableId, chunk_size: u32, stripe_size: u32) -> Self {
        Self {
            table,
            table_version: ChainTableVersion(0),
            chunk_size,
            stripe_size,
            version: 0,
            progressive_quota: 8,
            progressive_growth: 4,
            chains: ChainSelection::Unassigned,
        }
    }

    #[must_use]
    pub fn is_template(&self) -> bool {
        self.chains == ChainSelection::Unassigned
    }

    pub fn validate(&self) -> Result<()> {
        if self.chunk_size == 0 || self.chunk_size > MAX_CHUNK {
            return Err(bad("chunk size must be 1 byte to 1 MiB less 16 KiB"));
        }
        if !(1..=MAX_STRIPE).contains(&self.stripe_size) {
            return Err(bad("unsupported stripe size"));
        }
        if self.table.get() == 0 {
            return Err(bad("chain table zero"));
        }
        match (self.progressive_quota, self.progressive_growth) {
            (0, 0) | (1.., 2..) => {}
            _ => {
                return Err(bad(
                    "a progressive stripe needs a quota and a growth over 1",
                ));
            }
        }
        match &self.chains {
            ChainSelection::Unassigned => return Ok(()),
            ChainSelection::Range { first: 0, .. } => return Err(bad("chain position zero")),
            ChainSelection::Range { first, .. }
                if first.checked_add(self.stripe_size).is_none() =>
            {
                return Err(bad("chain range overflows"));
            }
            ChainSelection::Range { .. } => {}
            ChainSelection::List(chains) => {
                if chains.len() != self.stripe_size as usize || chains.contains(&0) {
                    return Err(bad("chain list does not match the stripe"));
                }
            }
        }
        if self.table_version.get() == 0 {
            return Err(bad("assigned chains need a table version"));
        }
        Ok(())
    }

    /// Reject a template, whose chunks have no chain.
    pub fn validate_file(&self) -> Result<()> {
        if self.is_template() {
            return Err(bad("no chains assigned"));
        }
        self.validate()
    }

    /// The chunk holding a byte offset.
    pub fn chunk_index(&self, offset: u64) -> Result<u32> {
        let chunk = offset
            .checked_div(u64::from(self.chunk_size))
            .ok_or_else(|| bad("chunk size zero"))?;
        u32::try_from(chunk)
            .map_err(|_| ThreeFsError::new(StatusCode::FileTooLarge, "offset beyond last chunk"))
    }

    fn stages(&self) -> impl Iterator<Item = (u64, u64)> {
        let (full, growth) = (
            u64::from(self.stripe_size),
            u64::from(self.progressive_growth).max(2),
        );
        let mut next = Some((0, if self.progressive_quota == 0 { full } else { 1 }));
        std::iter::from_fn(move || {
            let (before, width) = next?;
            next = (width < full).then(|| (width, full.min(width * growth)));
            Some((before, width))
        })
    }

    /// Position within the stripe of a chunk.
    #[must_use]
    pub fn slot(&self, chunk: u32) -> u32 {
        let (chunk, quota) = (u64::from(chunk), u64::from(self.progressive_quota));
        for (before, width) in self.stages() {
            if chunk < quota * width {
                return (before + (chunk - quota * before) % (width - before)) as u32;
            }
        }
        let full = u64::from(self.stripe_size).max(1);
        ((chunk - quota * full) % full) as u32
    }

    /// How many leading stripe positions can hold data of a file this long.
    /// Queries over all chunks of a file need to visit only these.
    #[must_use]
    pub fn width(&self, length: u64) -> u32 {
        let chunks = length.div_ceil(u64::from(self.chunk_size).max(1));
        if self.progressive_quota == 0 {
            return chunks.min(u64::from(self.stripe_size)) as u32;
        }
        let quota = u64::from(self.progressive_quota);
        self.stages()
            .find(|(_, width)| chunks <= quota * width)
            .map_or(
                self.stripe_size,
                |(_, width)| {
                    if chunks == 0 { 0 } else { width as u32 }
                },
            )
    }
}

/// The chain of every stripe position. Build it once per open file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StripeMap {
    layout: Layout,
    positions: Vec<u32>,
}

fn mix(state: &mut u64) -> u64 {
    *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = *state;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

impl StripeMap {
    pub fn new(layout: &Layout) -> Result<Self> {
        layout.validate_file()?;
        let positions = match &layout.chains {
            ChainSelection::Unassigned => return Err(bad("no chains assigned")),
            ChainSelection::List(chains) => chains.clone(),
            ChainSelection::Range { first, seed } => {
                let mut chains: Vec<u32> = (*first..first + layout.stripe_size).collect();
                if *seed != 0 {
                    // Part of the durable format. Never change this order.
                    let mut state = *seed;
                    for last in (1..chains.len()).rev() {
                        let other = mix(&mut state) % (last as u64 + 1);
                        chains.swap(last, other as usize);
                    }
                }
                chains
            }
        };
        Ok(Self {
            layout: layout.clone(),
            positions,
        })
    }

    #[must_use]
    pub fn layout(&self) -> &Layout {
        &self.layout
    }

    #[must_use]
    pub fn chain(&self, chunk: u32) -> ChainRef {
        self.reference(self.positions[self.layout.slot(chunk) as usize])
    }

    /// Every chain that can hold data of a file of this length.
    pub fn chains(&self, length: u64) -> impl Iterator<Item = ChainRef> {
        self.positions[..self.layout.width(length) as usize]
            .iter()
            .map(|&index| self.reference(index))
    }

    fn reference(&self, index: u32) -> ChainRef {
        ChainRef {
            table: self.layout.table,
            table_version: self.layout.table_version,
            index,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn layout(stripe: u32, quota: u8, growth: u8) -> Layout {
        Layout {
            table_version: ChainTableVersion(1),
            progressive_quota: quota,
            progressive_growth: growth,
            chains: ChainSelection::Range { first: 1, seed: 9 },
            ..Layout::template(ChainTableId(1), 1024, stripe)
        }
    }

    #[test]
    fn progressive_stages_fill_new_chains_to_the_quota_then_rotate() {
        let wide = layout(6, 2, 3);
        // Widths 1, 3 and 6 with two chunks per chain.
        let slots: Vec<u32> = (0..18).map(|chunk| wide.slot(chunk)).collect();
        assert_eq!(
            slots,
            [0, 0, 1, 2, 1, 2, 3, 4, 5, 3, 4, 5, 0, 1, 2, 3, 4, 5]
        );
        assert_eq!(layout(6, 0, 0).slot(8), 2);
        assert!(wide.slot(u32::MAX) < 6);
    }

    #[test]
    fn width_covers_every_used_slot_for_all_policies() {
        for stripe in 1..=20 {
            for (quota, growth) in [(0, 0), (1, 2), (3, 4), (8, 4), (254, 254)] {
                let layout = layout(stripe, quota, growth);
                layout.validate_file().unwrap();
                assert_eq!(layout.width(0), 0);
                let mut counts = vec![0_u32; stripe as usize];
                for chunk in 0..2000 {
                    let slot = layout.slot(chunk);
                    counts[slot as usize] += 1;
                    let end = (u64::from(chunk) + 1) * 1024;
                    let used = counts.iter().rposition(|&n| n > 0).unwrap() as u32 + 1;
                    assert!(layout.width(end - 1023) >= used, "{stripe} {quota} {chunk}");
                    assert_eq!(layout.width(end - 1023), layout.width(end));
                }
                let full = 2000 / stripe;
                if u32::from(quota) * stripe < 2000 {
                    assert!(counts.iter().all(|&n| n.abs_diff(full) <= 1));
                }
            }
        }
    }

    #[test]
    fn a_shuffled_range_is_a_fixed_permutation() {
        let map = StripeMap::new(&layout(8, 0, 0)).unwrap();
        let order: Vec<u32> = (0..8).map(|chunk| map.chain(chunk).index).collect();
        assert_eq!(order, ORDER);
        let mut sorted = order.clone();
        sorted.sort_unstable();
        assert_eq!(sorted, (1..=8).collect::<Vec<_>>());
        assert_eq!(map.chains(3 * 1024).count(), 3);
        assert_eq!(map.chain(0).position(4), Some((order[0] as usize - 1) % 4));
        assert_eq!(map.chain(0).position(0), None);
    }
    // Stored files depend on this permutation of seed 9.
    const ORDER: [u32; 8] = [4, 7, 6, 2, 8, 1, 3, 5];

    #[test]
    fn invalid_layouts_are_rejected() {
        let good = layout(4, 8, 4);
        good.validate_file().unwrap();
        let template = Layout::template(ChainTableId(1), 1024, 4);
        template.validate().unwrap();
        assert!(template.validate_file().is_err());
        assert!(StripeMap::new(&template).is_err());
        let with = |change: fn(&mut Layout)| {
            let mut changed = good.clone();
            change(&mut changed);
            changed.validate().unwrap_err();
        };
        with(|l| l.chunk_size = 0);
        with(|l| l.chunk_size = MAX_CHUNK + 1);
        with(|l| l.stripe_size = 0);
        with(|l| l.stripe_size = MAX_STRIPE + 1);
        with(|l| l.table = ChainTableId(0));
        with(|l| l.table_version = ChainTableVersion(0));
        with(|l| l.progressive_growth = 1);
        with(|l| l.progressive_quota = 0);
        with(|l| l.chains = ChainSelection::List(vec![1, 2, 3]));
        with(|l| l.chains = ChainSelection::List(vec![1, 2, 3, 0]));
        with(|l| l.chains = ChainSelection::Range { first: 0, seed: 0 });
        with(|l| {
            l.chains = ChainSelection::Range {
                first: u32::MAX,
                seed: 0,
            };
        });
        assert_eq!(good.chunk_index(1023).unwrap(), 0);
        assert_eq!(
            good.chunk_index(1024 << 32).unwrap_err().code(),
            StatusCode::FileTooLarge
        );
    }
}
