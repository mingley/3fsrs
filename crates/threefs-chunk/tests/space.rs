//! Behaviour of nearly full stores with chunks of many sizes.

use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;

use threefs_chunk::{ChunkEngine, EngineConfig, PAGE, RESERVE_LIMIT};
use threefs_core::{ChunkId, ChunkVer, StatusCode};

const MIB: u64 = 1 << 20;
const LARGE: usize = 64 << 10;

struct Store(PathBuf);

impl Store {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let serial = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = Path::new(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("space-{}-{serial}", std::process::id()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    /// Regions of 1 MiB, and the reserve.
    fn open(&self, regions: u32) -> ChunkEngine {
        let config = EngineConfig {
            max_chunk: LARGE as u32,
            regions: regions + 1,
        };
        ChunkEngine::open_with_config(&self.0, config).unwrap()
    }

    fn blocks(&self) -> u64 {
        fs::metadata(self.0.join("extents.bin")).unwrap().blocks() * 512
    }
}

impl Drop for Store {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

fn id(n: usize) -> ChunkId {
    ChunkId::new((n as u32).to_be_bytes())
}

fn data(n: usize, len: usize) -> Vec<u8> {
    (0..len).map(|i| (n * 31 + i / 7) as u8).collect()
}

/// Write until the store is full. Returns how many fit.
fn fill(db: &ChunkEngine, from: usize, len: usize) -> usize {
    for n in from.. {
        if let Err(error) = db.put(id(n), ChunkVer(1), &data(n, len)) {
            assert_eq!(error.code(), StatusCode::NoSpace);
            return n - from;
        }
    }
    unreachable!()
}

#[test]
fn a_full_store_accepts_the_tombstone_of_every_chunk() {
    for (len, slots) in [(4096, 256), (5000, 128), (LARGE, 16)] {
        let dir = Store::new();
        let db = dir.open(3);
        let count = fill(&db, 0, len);
        assert_eq!(count, 3 * slots);
        assert_eq!(db.space().free, 0);
        let refused = db.put(id(count), ChunkVer(1), b"small").unwrap_err();
        assert_eq!(refused.code(), StatusCode::NoSpace);
        // Too large for the reserve.
        let refused = db.put_from_reserve(id(0), ChunkVer(2), &data(0, 20 << 10));
        assert_eq!(refused.unwrap_err().code(), StatusCode::NoSpace);
        for n in 0..count {
            // Each one is durable before the chunk it replaces is gone.
            if n % 2 == 0 {
                db.put_from_reserve(id(n), ChunkVer(2), b"gone").unwrap();
            } else {
                // It may take as much as it frees.
                let image = vec![7; len.min(RESERVE_LIMIT as usize)];
                let image = if n % 5 == 0 { &image[..] } else { b"gone" };
                db.stage_from_reserve(id(n), ChunkVer(2), image).unwrap();
                db.commit_deferred(&id(n), ChunkVer(2)).unwrap();
            }
        }
        drop(db);
        let db = dir.open(3);
        assert_eq!(db.used_slots(), count);
        for n in 0..count {
            assert_eq!(db.get(&id(n)).unwrap().meta().version, ChunkVer(2));
            db.remove(&id(n)).unwrap();
        }
        assert_eq!(db.space().free, 3 * MIB);
        assert_eq!(fill(&db, 0, len), count, "nothing leaked");
    }
}

#[test]
fn a_store_full_of_small_chunks_takes_large_ones_once_most_are_deleted() {
    const REGIONS: u32 = 8;
    let dir = Store::new();
    let db = dir.open(REGIONS);
    let count = fill(&db, 0, 4096);
    assert_eq!(count, REGIONS as usize * 256);
    // Every region keeps an eighth of its chunks.
    let kept = |n: usize| n % 8 == 3;
    for n in (0..count).filter(|&n| !kept(n)) {
        db.remove(&id(n)).unwrap();
    }
    assert_eq!(db.active_regions(), REGIONS as usize);
    let free = db.space().free;
    assert_eq!(free, 7 * MIB);
    let large = fill(&db, count, LARGE);
    assert_eq!((large * LARGE) as u64, free);
    assert_eq!(db.space().free, 0);
    drop(db);
    let db = dir.open(REGIONS);
    for n in (0..count).filter(|&n| kept(n)) {
        assert_eq!(db.get(&id(n)).unwrap().read().unwrap(), data(n, 4096));
    }
    for n in count..count + large {
        assert_eq!(db.get(&id(n)).unwrap().read().unwrap(), data(n, LARGE));
    }
}

#[test]
fn a_chunk_in_use_does_not_keep_others_from_making_room() {
    let dir = Store::new();
    let db = dir.open(4);
    let count = fill(&db, 0, 4096);
    for n in (0..count).filter(|n| n % 256 >= 40) {
        db.remove(&id(n)).unwrap();
    }
    // An old reader, a staged version and a prepared one, in one region each.
    let reader = db.get(&id(0)).unwrap();
    db.remove(&id(0)).unwrap();
    db.stage(id(256), ChunkVer(2), b"staged").unwrap();
    let large = fill(&db, count, LARGE);
    // They could be in up to three regions, but there are four.
    assert!((16..=48).contains(&large), "{large}");
    assert_eq!(reader.read().unwrap(), data(0, 4096));
    db.commit(&id(256), ChunkVer(2)).unwrap();
    drop(reader);
    assert_eq!(large + fill(&db, count + large, LARGE), 48);
}

#[test]
fn free_regions_give_their_blocks_back_and_borrowed_slots_are_returned() {
    let dir = Store::new();
    let db = dir.open(8);
    let count = fill(&db, 0, LARGE);
    let full = dir.blocks();
    assert!(full >= 8 * MIB);
    // Small chunks end up in slots for large ones.
    for n in (0..count).filter(|n| n % 16 < 4) {
        db.remove(&id(n)).unwrap();
        db.put(id(n), ChunkVer(2), &data(n, 100)).unwrap();
    }
    for n in (0..count).filter(|n| n % 16 >= 4 && n % 3 != 0) {
        db.remove(&id(n)).unwrap();
    }
    while db.is_untidy() {
        db.tidy().unwrap();
    }
    db.compact_once().unwrap();
    let space = db.space();
    assert!(space.used + space.free <= space.capacity);
    let live: u64 = db.list_sizes();
    assert_eq!(space.used, live, "every chunk is in a slot of its size");
    if cfg!(target_os = "linux") && dir.blocks() < full {
        // One partly filled region of each class at most, and no other blocks.
        assert!(dir.blocks() <= live + 2 * MIB, "{} blocks", dir.blocks());
    }
}

/// What `room` promises has to fit, however the holes are spread. Small chunks
/// in larger slots make it wrong by up to a region.
#[test]
fn the_room_of_a_class_counts_only_what_its_chunks_can_use() {
    const REGIONS: u32 = 6;
    let sizes = [100, 5000, 9000, 20_000, 33_000, LARGE];
    for len in sizes {
        for keep in [2, 3, 5, 40] {
            let dir = Store::new();
            let db = dir.open(REGIONS);
            let mut count = 0;
            while db
                .put(id(count), ChunkVer(1), &data(count, sizes[count % 6]))
                .is_ok()
            {
                count += 1;
            }
            for n in (0..count).filter(|n| n * 7 % keep != 0) {
                db.remove(&id(n)).unwrap();
            }
            let class = |len: usize| usize::from(db.config().class_of(len as u32));
            let room = db.room();
            assert_eq!(room.len(), class(LARGE) + 1);
            let room = room[class(len)];
            let slot = len.next_multiple_of(PAGE as usize);
            let stored = (fill(&db, count, len) * slot) as u64;
            assert!(
                stored + MIB >= room && stored <= room + 5 * MIB && stored > 0,
                "{len} {keep}: {stored} of {room}"
            );
        }
    }
}

/// Small chunks in borrowed slots, like tombstones of a full store, must not
/// keep whole regions from others.
#[test]
fn small_chunks_leave_borrowed_slots_when_there_are_others() {
    let dir = Store::new();
    let mut db = dir.open(3);
    let mut next = 0;
    let mut counts = Vec::new();
    for round in 0..12 {
        let count = fill(&db, next, LARGE);
        for n in next..next + count {
            db.put_from_reserve(id(n), ChunkVer(2), b"gone").unwrap();
        }
        next += count;
        counts.push(count);
        // The tombstones so far need no more regions than they fill.
        let small = (next - count).div_ceil(256);
        assert_eq!(count, 16 * (3 - small), "{counts:?}");
        if round % 4 == 3 {
            drop(db);
            db = dir.open(3);
        }
        while db.is_untidy() {
            db.tidy().unwrap();
        }
    }
}

trait Sizes {
    /// Smallest slots that the live chunks could have, in bytes.
    fn list_sizes(&self) -> u64;
}

impl Sizes for ChunkEngine {
    fn list_sizes(&self) -> u64 {
        let page = self.sync_page(&[], None, usize::MAX, usize::MAX).unwrap();
        let slot = |len: u32| u64::from(len.max(1).next_multiple_of(PAGE));
        page.entries.iter().map(|e| slot(e.meta.len)).sum()
    }
}

/// Many threads replace chunks of changing sizes in a store that is almost
/// full. All of them need room at once, own the keys that others would like to
/// move, and must still finish.
#[test]
fn concurrent_writers_in_a_nearly_full_store_neither_block_nor_fail() {
    const WRITERS: usize = 8;
    const KEYS: usize = 60;
    let dir = Store::new();
    let db = dir.open(14);
    let sizes = [100, 4096, 9000, 20_000, 33_000, LARGE];
    let size = |n: usize, version: u32| sizes[(n + version as usize * 5) % sizes.len()];
    thread::scope(|scope| {
        for writer in 0..WRITERS {
            let db = &db;
            scope.spawn(move || {
                for version in 1..=12 {
                    for n in (0..KEYS).map(|k| k * WRITERS + writer) {
                        let data = data(n, size(n, version));
                        let version = ChunkVer(version);
                        match n % 3 {
                            0 => drop(db.put(id(n), version, &data).unwrap()),
                            _ => {
                                db.stage(id(n), version, &data).unwrap();
                                db.commit_deferred(&id(n), version).unwrap();
                            }
                        }
                    }
                }
            });
        }
        scope.spawn(|| {
            for _ in 0..20 {
                db.tidy().unwrap();
                db.compact_once().unwrap();
            }
        });
    });
    db.flush().unwrap();
    assert_eq!(db.used_slots(), WRITERS * KEYS);
    drop(db);
    let db = dir.open(14);
    for n in 0..WRITERS * KEYS {
        let chunk = db.get(&id(n)).unwrap();
        assert_eq!(chunk.meta().version, ChunkVer(12));
        assert_eq!(chunk.read().unwrap(), data(n, size(n, 12)));
    }
}
