//! Fixed-size summaries of a table of any size.

use std::collections::HashMap;

use bytes::Bytes;

/// Eight buckets per factor of two, so a bucket spans at most 1/8 of its age.
const STEPS: u32 = 3;
const BUCKETS: usize = ((64 - STEPS as usize) << STEPS) + (1 << STEPS);

fn bucket(micros: u64) -> usize {
    match micros.checked_ilog2() {
        Some(log) if log >= STEPS => {
            let shift = log - STEPS;
            ((shift as usize + 1) << STEPS) + ((micros >> shift) as usize & ((1 << STEPS) - 1))
        }
        _ => micros as usize,
    }
}

/// The greatest value in a bucket.
fn upper(bucket: usize) -> u64 {
    let group = bucket >> STEPS;
    if group == 0 {
        return bucket as u64;
    }
    let shift = group - 1;
    let start = ((1 << STEPS) + (bucket & ((1 << STEPS) - 1)) as u64) << shift;
    start + ((1 << shift) - 1)
}

/// A histogram of ages in microseconds, by blobs and by bytes.
#[derive(Clone, PartialEq, Eq)]
pub struct Ages {
    blobs: Box<[u64; BUCKETS]>,
    bytes: Box<[u64; BUCKETS]>,
}

impl Default for Ages {
    fn default() -> Self {
        Self {
            blobs: Box::new([0; BUCKETS]),
            bytes: Box::new([0; BUCKETS]),
        }
    }
}

impl std::fmt::Debug for Ages {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Ages")
            .field("count", &self.count())
            .field("median", &self.quantile(0.5))
            .finish_non_exhaustive()
    }
}

impl Ages {
    pub(crate) fn add(&mut self, micros: u64, bytes: u64) {
        let at = bucket(micros);
        self.blobs[at] += 1;
        self.bytes[at] += bytes;
    }

    #[must_use]
    pub fn count(&self) -> u64 {
        self.blobs.iter().sum()
    }

    /// The age that this share of all blobs does not exceed, up to 1/8 too
    /// high. `None` without any blobs.
    #[must_use]
    pub fn quantile(&self, share: f64) -> Option<u64> {
        let count = self.count();
        let rank = ((count as f64 * share).ceil() as u64).clamp(1, count.max(1));
        let mut seen = 0;
        (0..BUCKETS).find_map(|at| {
            seen += self.blobs[at];
            (seen >= rank).then(|| upper(at))
        })
    }

    /// How to drop at least `excess` bytes, oldest first.
    pub(crate) fn cut(&self, excess: u64) -> Cut {
        let mut left = excess;
        for at in (0..BUCKETS).rev() {
            if self.bytes[at] >= left {
                return Cut { bucket: at, left };
            }
            left -= self.bytes[at];
        }
        Cut {
            bucket: 0,
            left: u64::MAX,
        }
    }
}

/// Drop everything older than one bucket, and `left` bytes from within it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Cut {
    bucket: usize,
    left: u64,
}

impl Cut {
    /// Whether a blob of this age and size has to go. It then counts as gone.
    pub fn take(&mut self, micros: u64, bytes: u64) -> bool {
        let at = bucket(micros);
        if at == self.bucket && self.left > 0 {
            self.left = self.left.saturating_sub(bytes);
            return true;
        }
        at > self.bucket
    }
}

/// A tree of blobs, by the reads of all its blobs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HotRoot {
    pub root: Bytes,
    /// Never too low.
    pub reads: u64,
    /// By how much `reads` may be too high.
    pub error: u64,
}

/// The Space-Saving summary of Metwally, Agrawal and El Abbadi. Any root with
/// more than `total / capacity` reads is certain to be present.
#[derive(Debug, Default)]
pub(crate) struct Hottest {
    capacity: usize,
    roots: HashMap<Bytes, (u64, u64)>,
}

impl Hottest {
    pub fn new(wanted: usize) -> Self {
        Self {
            capacity: wanted.saturating_mul(8),
            roots: HashMap::new(),
        }
    }

    pub fn add(&mut self, root: &Bytes, reads: u64) {
        if reads == 0 || self.capacity == 0 {
            return;
        }
        if let Some((total, _)) = self.roots.get_mut(root) {
            *total = total.saturating_add(reads);
            return;
        }
        let mut floor = 0;
        if self.roots.len() == self.capacity {
            let least = self.roots.iter().min_by_key(|(_, (total, _))| *total);
            let (least, (total, _)) = least.expect("nonzero capacity");
            floor = *total;
            let least = least.clone();
            self.roots.remove(&least);
        }
        self.roots
            .insert(root.clone(), (floor.saturating_add(reads), floor));
    }

    pub fn top(self, wanted: usize) -> Vec<HotRoot> {
        let mut roots: Vec<_> = self
            .roots
            .into_iter()
            .map(|(root, (reads, error))| HotRoot { root, reads, error })
            .collect();
        roots.sort_by(|a, b| b.reads.cmp(&a.reads).then_with(|| a.root.cmp(&b.root)));
        roots.truncate(wanted);
        roots
    }
}

/// The blobs that a pass left in place. Not a snapshot: blobs written
/// meanwhile may be missing. After a failure, whole chains may be.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TableStats {
    pub blobs: u64,
    /// Bytes of data, not counting replicas, parity or headers.
    pub bytes: u64,
    /// Bounds of the last use, in microseconds since the Unix epoch.
    pub oldest: Option<u64>,
    pub newest: Option<u64>,
    /// Time since the last use.
    pub idle: Ages,
    /// Time from creation to the last read, for blobs known to be read.
    pub reuse: Ages,
    /// Trees with the most reads. Empty if reads are not recorded.
    pub hottest: Vec<HotRoot>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buckets_are_contiguous_ordered_and_narrow() {
        assert_eq!(bucket(u64::MAX), BUCKETS - 1);
        assert_eq!(upper(BUCKETS - 1), u64::MAX);
        for at in 0..BUCKETS - 1 {
            let last = upper(at);
            assert_eq!(bucket(last), at);
            assert_eq!(bucket(last + 1), at + 1);
            let width = upper(at + 1) - last;
            assert!(width == 1 || width <= (last + 1) / 8, "bucket {at}");
        }
    }

    #[test]
    fn quantiles_are_never_low_and_at_most_an_eighth_high() {
        let mut ages = Ages::default();
        assert_eq!(ages.quantile(0.5), None);
        for age in 1..=10_000 {
            ages.add(age, 1);
        }
        for share in [0.0, 0.01, 0.5, 0.9, 0.99, 1.0] {
            let exact = ((10_000.0 * share) as u64).max(1);
            let found = ages.quantile(share).unwrap();
            assert!(exact <= found && found <= exact + exact / 8, "{share}");
        }
    }

    #[test]
    fn a_cut_drops_the_oldest_and_just_enough() {
        for excess in [1, 7, 500, 4_999, 5_000] {
            let mut ages = Ages::default();
            (1..=1_000).for_each(|age| ages.add(age, 5));
            let mut cut = ages.cut(excess);
            let mut dropped = Vec::new();
            for age in 1..=1_000 {
                if cut.take(age, 5) {
                    dropped.push(age);
                }
            }
            assert_eq!(dropped.len() as u64, excess.div_ceil(5));
            // Within a bucket, the order does not matter.
            let kept = (1..=1_000).filter(|age| !dropped.contains(age)).max();
            assert!(kept.is_none_or(|kept| bucket(kept) <= bucket(dropped[0])));
        }
        let mut all = Ages::default().cut(1);
        assert!(all.take(0, 1) && all.take(u64::MAX, 1));
    }

    #[test]
    fn heavy_roots_survive_many_light_ones() {
        let mut hot = Hottest::new(2);
        for light in 0..1_000_u32 {
            hot.add(&Bytes::copy_from_slice(&light.to_be_bytes()), 1);
            hot.add(&Bytes::from_static(b"first"), 3);
            hot.add(&Bytes::from_static(b"second"), 2);
        }
        let top = hot.top(2);
        assert_eq!(top[0].root, "first");
        assert_eq!(top[1].root, "second");
        for (found, exact) in top.iter().zip([3_000, 2_000]) {
            assert!(found.reads >= exact && found.reads - found.error <= exact);
        }
    }
}
