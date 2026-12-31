//! When clients last read each chunk of a target, for cache eviction.
//!
//! The record lives in memory only and has a fixed size, so it can forget.
//! It never forgets silently: the answer for a chunk is always a time after
//! which this target did not serve it to a client in this process. Losing an
//! entry, or all of them in a restart, moves that time forward. A collector
//! then keeps a chunk for longer than needed, and never evicts it too early
//! on the word of this target. A target that left the chain cannot answer,
//! so reads that only it served are lost with it.

use std::hash::{BuildHasher, RandomState};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use threefs_core::ChunkId;

/// With its lock a bucket fills two cache lines.
const WAYS: usize = 7;
/// 16 MiB per target, for its 900,000 most recently read chunks.
const BUCKETS: usize = 1 << 17;

/// Two chunks can share an entry, about once in 600 million pairs within one
/// bucket. Both then look as recently used as the later one.
#[derive(Clone, Copy, Default)]
struct Entry {
    tag: u32,
    /// Zero marks a free entry.
    count: u32,
    last: u64,
}

struct Bucket {
    /// No chunk without an entry was read after this time.
    horizon: u64,
    entries: [Entry; WAYS],
}

/// Times are in microseconds since the Unix epoch, on this server's clock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Access {
    /// Not read after this time.
    pub last: u64,
    /// Reads since the entry was made. At zero, `last` is only a bound.
    pub count: u32,
}

pub(crate) struct AccessLog {
    hasher: RandomState,
    buckets: Box<[Mutex<Bucket>]>,
}

fn now() -> u64 {
    let elapsed = SystemTime::now().duration_since(UNIX_EPOCH);
    elapsed.map_or(0, |time| time.as_micros() as u64)
}

impl AccessLog {
    pub fn new() -> Self {
        Self::with_buckets(BUCKETS, now())
    }

    fn with_buckets(count: usize, start: u64) -> Self {
        assert!(count.is_power_of_two());
        let bucket = || {
            Mutex::new(Bucket {
                horizon: start,
                entries: [Entry::default(); WAYS],
            })
        };
        Self {
            hasher: RandomState::new(),
            buckets: std::iter::repeat_with(bucket).take(count).collect(),
        }
    }

    fn locate(&self, chunk: &ChunkId) -> (&Mutex<Bucket>, u32) {
        let hash = self.hasher.hash_one(chunk);
        let bucket = hash as usize & (self.buckets.len() - 1);
        (&self.buckets[bucket], (hash >> 32) as u32)
    }

    /// Call after the read, with the chunks that existed.
    pub fn record<'a>(&self, chunks: impl IntoIterator<Item = &'a ChunkId>) {
        self.record_at(chunks, now());
    }

    fn record_at<'a>(&self, chunks: impl IntoIterator<Item = &'a ChunkId>, now: u64) {
        for chunk in chunks {
            let (bucket, tag) = self.locate(chunk);
            let mut bucket = bucket.lock().unwrap();
            let Bucket { horizon, entries } = &mut *bucket;
            let known = entries.iter().position(|e| e.count != 0 && e.tag == tag);
            let entry = match known {
                Some(index) => &mut entries[index],
                None => {
                    // Free entries have time zero, so they go first.
                    let oldest = entries.iter_mut().min_by_key(|e| e.last).unwrap();
                    *horizon = (*horizon).max(oldest.last);
                    *oldest = Entry {
                        tag,
                        ..Entry::default()
                    };
                    oldest
                }
            };
            // The clock can step back, and threads can arrive out of order.
            entry.last = entry.last.max(now).max(1);
            entry.count = entry.count.saturating_add(1);
        }
    }

    pub fn get(&self, chunk: &ChunkId) -> Access {
        let (bucket, tag) = self.locate(chunk);
        let bucket = bucket.lock().unwrap();
        let known = bucket.entries.iter().find(|e| e.count != 0 && e.tag == tag);
        known.map_or(
            Access {
                last: bucket.horizon,
                count: 0,
            },
            |entry| Access {
                last: entry.last,
                count: entry.count,
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    fn key(n: u64) -> ChunkId {
        ChunkId::new(n.to_be_bytes())
    }

    #[test]
    fn a_full_log_forgets_the_oldest_reads_and_admits_it() {
        // The mutexes of other systems need more than the 4 bytes of a futex.
        #[cfg(target_os = "linux")]
        assert_eq!(size_of::<Mutex<Bucket>>(), 128);
        let log = AccessLog::with_buckets(4, 100);
        assert_eq!(
            log.get(&key(0)),
            Access {
                last: 100,
                count: 0
            }
        );

        let mut truth = HashMap::new();
        let mut state = 7_u64;
        let mut forgotten = 0;
        for now in 101..5000 {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            // Most reads go to a few chunks.
            let n = if state & 3 == 0 {
                state >> 8 & 255
            } else {
                state >> 8 & 7
            };
            log.record_at([&key(n)], now);
            truth.insert(n, now);
            assert_eq!(log.get(&key(n)).last, now);
            for (&n, &last) in &truth {
                let access = log.get(&key(n));
                if access.count == 0 {
                    assert!(access.last >= last, "chunk {n} looks older than it is");
                    forgotten += 1;
                } else {
                    assert_eq!(access.last, last);
                }
            }
        }
        assert!(forgotten > 0);
        let entries: usize = (0..256).filter(|&n| log.get(&key(n)).count > 0).count();
        assert_eq!(entries, 4 * WAYS);
    }

    #[test]
    fn a_clock_that_steps_back_does_not_age_a_chunk() {
        let log = AccessLog::with_buckets(1, 100);
        log.record_at([&key(1), &key(1)], 500);
        log.record_at([&key(1)], 50);
        assert_eq!(
            log.get(&key(1)),
            Access {
                last: 500,
                count: 3
            }
        );
        // A first read before the start, on a clock that stepped back.
        log.record_at([&key(2)], 50);
        assert!(log.get(&key(2)).last >= 50);
    }
}
