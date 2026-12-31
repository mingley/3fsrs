//! Stable key-to-chain mapping. Persisted data depends on every constant in
//! this file, so change none of them. Add a new function instead.
//!
//! A chain list may only grow at its end. Jump hashing then moves about
//! `added / total` of the keys, where a modulus would move nearly all.

use threefs_core::{ChainId, Result};

use crate::codec::invalid;

const K1: u64 = 0x9e37_79b9_7f4a_7c15;
const K2: u64 = 0xe703_7ed1_a0b4_28db;

fn fold(a: u64, b: u64) -> u64 {
    let wide = u128::from(a) * u128::from(b);
    wide as u64 ^ (wide >> 64) as u64
}

/// Hash a sequence of byte strings. Field boundaries are significant.
pub(crate) fn hash64(seed: u64, fields: &[&[u8]]) -> u64 {
    let mut state = fold(seed ^ K1, K2);
    for field in fields {
        let (words, tail) = field.as_chunks::<8>();
        for word in words {
            state = fold(state ^ u64::from_le_bytes(*word) ^ K1, K2);
        }
        let mut last = [0; 8];
        last[..tail.len()].copy_from_slice(tail);
        state = fold(state ^ u64::from_le_bytes(last) ^ K2, K1);
        state = fold(state ^ field.len() as u64 ^ K1, K2);
    }
    // Avalanche the low bits, which select a slot.
    state ^= state >> 32;
    state = state.wrapping_mul(K2);
    state ^ (state >> 29)
}

/// Lamping and Veach, "A Fast, Minimal Memory, Consistent Hash Algorithm".
fn jump(mut key: u64, buckets: usize) -> usize {
    let (mut bucket, mut next) = (0_i64, 0_i64);
    while next < buckets as i64 {
        bucket = next;
        key = key.wrapping_mul(2_862_933_555_777_941_757).wrapping_add(1);
        next = ((bucket + 1) as f64 * ((1_u64 << 31) as f64 / ((key >> 33) + 1) as f64)) as i64;
    }
    bucket as usize
}

/// How the blobs of one tree spread over the chains assigned to it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Spread {
    /// By key hash. Even when many branches share one root.
    Key,
    /// By depth. A single path of up to `width` blobs never reuses a chain,
    /// but every sibling at one depth lands on the same one.
    Depth,
}

/// Maps trees of blobs to a bounded, distinct set of chains each.
#[derive(Debug, Clone)]
pub struct Placement {
    chains: Vec<ChainId>,
    width: usize,
    spread: Spread,
}

/// Bounds the work to place one tree.
pub const MAX_WIDTH: usize = 256;

impl Placement {
    pub fn new(chains: Vec<ChainId>, width: usize, spread: Spread) -> Result<Self> {
        let distinct: std::collections::BTreeSet<_> = chains.iter().collect();
        if chains.is_empty() || distinct.len() != chains.len() {
            return Err(invalid("expected distinct, nonempty chains"));
        }
        if !(1..=chains.len().min(MAX_WIDTH)).contains(&width) {
            return Err(invalid("invalid number of chains per tree"));
        }
        Ok(Self {
            chains,
            width,
            spread,
        })
    }

    pub fn chains(&self) -> &[ChainId] {
        &self.chains
    }

    /// The `width` distinct chains of a tree, in slot order.
    pub fn tree(&self, table: &[u8], root: &[u8]) -> Vec<ChainId> {
        let base = hash64(1, &[table, root]);
        let mut taken = vec![false; self.chains.len()];
        let mut draw = 0_u64;
        (0..self.width)
            .map(|_| {
                loop {
                    let index = jump(hash64(base, &[&draw.to_le_bytes()]), self.chains.len());
                    draw += 1;
                    if !std::mem::replace(&mut taken[index], true) {
                        return self.chains[index];
                    }
                }
            })
            .collect()
    }

    pub fn slot(&self, key: &[u8], depth: u32) -> usize {
        match self.spread {
            Spread::Depth => depth as usize % self.width,
            Spread::Key => (hash64(2, &[key]) % self.width as u64) as usize,
        }
    }
}

/// The slot of a blob directory's stripe that holds the head of this name.
pub(crate) fn blob_slot(directory: u64, name: &[u8], slots: usize) -> usize {
    (hash64(4, &[&directory.to_be_bytes(), name]) % slots as u64) as usize
}

/// The slot for one part of a blob. Consecutive parts take consecutive ones.
pub(crate) fn part_slot(stamp: &[u8; 16], index: u32, slots: usize) -> usize {
    ((hash64(5, &[stamp]) % slots as u64 + u64::from(index)) % slots as u64) as usize
}

/// Inode numbers of the metadata service stay below 2^63.
pub(crate) fn blob_number(directory: u64, name: &[u8]) -> u64 {
    1 << 63 | hash64(6, &[&directory.to_be_bytes(), name]) >> 1
}

/// Place an independent key, such as a BlobKV record.
pub(crate) fn place(chains: &[ChainId], table: &[u8], key: &[u8]) -> ChainId {
    chains[jump(hash64(3, &[table, key]), chains.len())]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn chains(n: u32) -> Vec<ChainId> {
        (1..=n).map(ChainId).collect()
    }

    #[test]
    fn persisted_mapping_is_pinned() {
        assert_eq!(hash64(0, &[]), PIN_EMPTY);
        assert_eq!(hash64(1, &[b"table", b"0123456789"]), PIN_FIELDS);
        assert_ne!(hash64(1, &[b"ab", b"c"]), hash64(1, &[b"a", b"bc"]));
        assert_ne!(hash64(1, &[b"a"]), hash64(1, &[b"a\0"]));
        let p = Placement::new(chains(100), 4, Spread::Key).unwrap();
        assert_eq!(p.tree(b"table", b"root").map_ids(), PIN_TREE);
        assert_eq!(p.slot(b"key", 9), PIN_SLOT);
        assert_eq!(place(&chains(100), b"table", b"key"), ChainId(PIN_PLACE));
    }

    trait Ids {
        fn map_ids(self) -> Vec<u32>;
    }
    impl Ids for Vec<ChainId> {
        fn map_ids(self) -> Vec<u32> {
            self.into_iter().map(ChainId::get).collect()
        }
    }

    const PIN_EMPTY: u64 = 1487991496465883476;
    const PIN_FIELDS: u64 = 6458547628403634460;
    const PIN_TREE: [u32; 4] = [63, 3, 57, 17];
    const PIN_SLOT: usize = 3;
    const PIN_PLACE: u32 = 34;

    #[test]
    fn growth_moves_only_the_share_owned_by_new_chains() {
        let (old, new) = (chains(50), chains(55));
        let moved = (0..20_000_u32)
            .filter(|i| {
                let key = i.to_be_bytes();
                let (a, b) = (place(&old, b"t", &key), place(&new, b"t", &key));
                assert!(a == b || b.get() > 50, "keys may only move to new chains");
                a != b
            })
            .count();
        // The ideal is 5/55 = 9.1%.
        assert!((1_500..2_150).contains(&moved), "moved {moved}");
    }

    #[test]
    fn growth_keeps_most_tree_slots() {
        let old = Placement::new(chains(100), 16, Spread::Key).unwrap();
        let new = Placement::new(chains(110), 16, Spread::Key).unwrap();
        let mut moved = 0;
        for root in 0..1_000_u32 {
            let root = root.to_be_bytes();
            let (a, b) = (old.tree(b"t", &root), new.tree(b"t", &root));
            assert_eq!(
                b.iter().collect::<std::collections::BTreeSet<_>>().len(),
                16
            );
            moved += a.iter().zip(&b).filter(|(a, b)| a != b).count();
        }
        // The ideal is 9.1%. Redrawing after a changed collision adds some.
        let share = moved as f64 / 16_000.0;
        assert!((0.08..0.20).contains(&share), "moved {share}");
    }

    #[test]
    fn keys_balance_and_depth_never_reuses_a_chain_within_one_path() {
        let mut load = [0_u32; 40];
        for i in 0..40_000_u32 {
            load[place(&chains(40), b"t", &i.to_be_bytes()).get() as usize - 1] += 1;
        }
        assert!(load.iter().all(|n| (850..1_150).contains(n)), "{load:?}");
        let p = Placement::new(chains(64), 64, Spread::Depth).unwrap();
        let slots: std::collections::BTreeSet<_> = (0..64).map(|d| p.slot(b"any", d)).collect();
        assert_eq!(slots.len(), 64);
    }

    #[test]
    fn rejects_unusable_tables() {
        for (list, width) in [
            (vec![], 1),
            (chains(3), 0),
            (chains(3), 4),
            (vec![ChainId(1), ChainId(1)], 1),
            (chains(300), 257),
        ] {
            assert!(Placement::new(list, width, Spread::Key).is_err());
        }
    }
}
